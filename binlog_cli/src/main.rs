mod cli_client;
mod cli_options;

use clap::{Parser, Subcommand};
use serde::Serialize;
use std::env::current_dir;
use std::fmt::Debug;
use std::path::PathBuf;
use std::process;
use std::sync::atomic::Ordering;

use crate::cli_client::CliClient;
use crate::cli_options::{CliOptions, SinkKind};
use common::config::load_style::Format;
use common::config::DEFAULT_BINLOG_SERVER_ID;
use common::config::{read_config, BinlogConfig, FConfig};
use common::err::CResult;
use common::log::tracing_factory::{OutputType, TracingFactory, TracingFactoryOptions};
use common::pretty_util::to_string_pretty;
use connection::conn::ssl_mode::SslMode;
use relay_log::storage::storage_config::StorageConfig;

/// 配置与命令行都未指定时使用的默认 MySQL 主机
const DEFAULT_BINLOG_HOST: &str = "127.0.0.1";
/// 配置与命令行都未指定时使用的默认 MySQL 端口
const DEFAULT_BINLOG_PORT: u16 = 3306;

#[derive(Parser, Serialize, Debug, Clone)]
#[command(name = "binlog_cli")]
#[command(version)]
#[command(author = "rust-us <yueny09@163.com>")]
#[command(about = "MySQL binlog tool impl with Rust")]
#[command(
    long_about = "A high-performance MySQL binlog parser and reader tool written in Rust.
Supports real-time binlog streaming, multiple output formats, and flexible configuration options."
)]
pub(crate) struct CliArgs {
    /// 加载的配置文件路径
    /// #[arg(short, long)]的作用是为 config 参数设置单字母选项和长选项. 设置#[arg]后会将name放在Option选项中(变成了相当于关键字参数).
    #[arg(
        short,
        long,
        help = "Path to loaded configuration file",
        value_name = "FILE"
    )]
    pub config: Option<PathBuf>,

    #[command(subcommand)]
    command: Option<Commands>,

    #[arg(long, help = "shut down binlog cli")]
    pub stop: bool,

    ///////////////////////////////////////////////////
    // Cli Options //
    ///////////////////////////////////////////////////
    /// enable debug info
    #[arg(short, long, help = "enable debug mode", default_value_t = false)]
    pub debug: bool,

    #[arg(
        short,
        long,
        help = "output format: [yaml | json], default Yaml",
        default_value = "yaml"
    )]
    pub format: String,

    ///////////////////////////////////////////////////
    // Binlog Options //
    ///////////////////////////////////////////////////
    #[arg(long = "host", help = "mysql host", value_name = "host")]
    pub host: Option<String>,

    #[arg(long = "port", help = "mysql port, [1-65535]", value_name = "port")]
    pub port: Option<u16>,

    #[arg(
        short,
        long = "username",
        help = "mysql username",
        value_name = "username"
    )]
    pub username: Option<String>,

    #[arg(
        short,
        long = "password",
        help = "mysql password",
        value_name = "password"
    )]
    pub password: Option<String>,

    #[arg(
        long = "read-timeout-ms",
        help = "socket read timeout in ms for binlog streaming, controls shutdown latency (0 = driver default)",
        default_value_t = 1000
    )]
    pub read_timeout_ms: u64,

    #[arg(
        long = "heartbeat-interval-secs",
        help = "master heartbeat interval in seconds for idle liveness detection (0 = disable)",
        default_value_t = 30
    )]
    pub heartbeat_interval_secs: u64,

    #[arg(
        long = "server-id",
        help = "replica server id, must be non-zero to keep streaming",
        default_value_t = 65535
    )]
    pub server_id: u32,

    ///////////////////////////////////////////////////
    // SSL Options //
    ///////////////////////////////////////////////////
    #[arg(
        long = "ssl-mode",
        help = "ssl mode: [DISABLED | IF_AVAILABLE | REQUIRED | VERIFY_CA | VERIFY_IDENTITY]",
        default_value = "DISABLED"
    )]
    pub ssl_mode: String,

    #[arg(
        long = "ssl-root-cert",
        help = "CA root certificate path (.pem/.der)",
        value_name = "FILE"
    )]
    pub ssl_root_cert: Option<PathBuf>,

    #[arg(
        long = "ssl-client-pkcs12",
        help = "client certificate path (pkcs12)",
        value_name = "FILE"
    )]
    pub ssl_client_pkcs12: Option<PathBuf>,

    #[arg(
        long = "ssl-client-pkcs12-password",
        help = "client certificate password",
        value_name = "PASSWORD"
    )]
    pub ssl_client_pkcs12_password: Option<String>,

    ///////////////////////////////////////////////////
    // Sink & Pipeline Options //
    ///////////////////////////////////////////////////
    #[arg(
        long = "sink",
        help = "downstream sink: [stdout | file | null], default stdout",
        default_value = "stdout"
    )]
    pub sink: String,

    #[arg(
        long = "sink-file",
        help = "json-lines output file, required when --sink=file",
        value_name = "FILE"
    )]
    pub sink_file: Option<PathBuf>,

    #[arg(
        long = "pipeline-capacity",
        help = "bounded pipeline queue capacity (backpressure)",
        default_value_t = 1024
    )]
    pub pipeline_capacity: usize,

    #[arg(
        long = "print-events",
        help = "print each binlog event",
        default_value_t = false
    )]
    pub print_events: bool,

    ///////////////////////////////////////////////////
    // Checkpoint Options //
    ///////////////////////////////////////////////////
    #[arg(
        long = "checkpoint-interval",
        help = "persist binlog position every N events (0 = disable)",
        default_value_t = 1000
    )]
    pub checkpoint_interval: u64,

    #[arg(
        long = "no-resume",
        help = "ignore existing checkpoint, start from configured position",
        default_value_t = false
    )]
    pub no_resume: bool,
    ///////////////////////////////////////////////////
    // Just for test //
    ///////////////////////////////////////////////////
}

// must declared as private
#[derive(Subcommand, Serialize, Debug, Clone)]
enum Commands {
    // Usage: binlog_cli timestamp <TIMESTAMP>
    Timestamp { timestamp: String },
}

#[tokio::main]
async fn main() -> CResult<()> {
    let args = CliArgs::parse();

    // 处理停止命令
    if args.stop {
        println!("Stopping binlog CLI...");
        process::exit(0);
    }

    let format = Format::format(&args.format);

    if args.debug {
        eprintln!("args: \n{} ", to_string_pretty(&format, &args));
    }

    // 加载配置
    let config = match load_config(&args) {
        Ok(config) => config,
        Err(e) => {
            eprintln!("Error loading config: {}", e);
            process::exit(1);
        }
    };

    let rep_config = config.get_config();

    if args.debug {
        eprintln!("load config: \n{}", to_string_pretty(&format, &rep_config));
    }

    // 初始化日志
    let log_opt =
        TracingFactoryOptions::new(args.debug, OutputType::LOG, rep_config.base.get_log_dir());
    let log_factory = TracingFactory::init_log_with_options(log_opt);

    if args.debug {
        eprintln!("log_dir: {:?}", log_factory.get_log_dir());
    }

    let mut binlog_config = rep_config.binlog;

    if args.debug {
        eprintln!(
            "load binlog config: \n{}",
            to_string_pretty(&format, &binlog_config)
        );
    }

    // 合并 binlog 设置
    if let Err(e) = merge(&mut binlog_config, &args) {
        eprintln!("Error merging binlog config: {}", e);
        process::exit(1);
    }

    if args.debug {
        eprintln!(
            "final binlog config: {}",
            to_string_pretty(&format, &binlog_config)
        );
    }

    // 显示启动横幅
    print_banner(args.debug);

    // 验证配置
    if let Err(e) = validate_config(&binlog_config) {
        eprintln!("Configuration validation failed: {}", e);
        process::exit(1);
    }

    // 构建下游 Sink 选项
    let sink = match SinkKind::parse(args.sink.as_str()) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("Invalid sink: {}", e);
            process::exit(1);
        }
    };
    let sink_path = args
        .sink_file
        .as_ref()
        .map(|p| p.to_string_lossy().to_string());
    let storage_config = build_storage_config(&rep_config.base.get_log_dir());

    // 创建客户端
    let cli_options = CliOptions::new_with(
        args.debug,
        args.print_events,
        format,
        sink,
        sink_path,
        args.pipeline_capacity,
        args.checkpoint_interval,
        !args.no_resume,
    );
    let mut client = CliClient::new(cli_options, binlog_config, storage_config);

    // 优雅停机: 监听 Ctrl+C 并置位停止标志
    let stop = client.stop_handle();
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            println!("\nReceived interrupt signal, shutting down...");
            stop.store(true, Ordering::SeqCst);
        }
    });

    // 运行端到端闭环: binlog 采集 -> 中继日志落盘 -> Sink 投递
    match client.run() {
        Ok(_) => {
            println!("Binlog CLI stopped");
        }
        Err(e) => {
            eprintln!("Binlog CLI stopped with error: {}", e);
            process::exit(1);
        }
    }

    Ok(())
}

/// 基于日志目录构建中继日志存储配置
fn build_storage_config(log_dir: &Option<String>) -> StorageConfig {
    let base_dir = log_dir
        .clone()
        .unwrap_or_else(|| "/tmp/replayer".to_string());
    let relay_log_dir = PathBuf::from(base_dir).join("relay_log");

    let mut storage_config = StorageConfig::default();
    storage_config.set_relay_log_dir(relay_log_dir.to_string_lossy().to_string());
    storage_config
}

// 加载配置文件， 读取配置
fn load_config(args: &CliArgs) -> CResult<FConfig> {
    let config_path = get_config_path(&args);

    let config = if let Some(path) = config_path {
        if path.exists() {
            match read_config(path) {
                Ok(config) => FConfig::new(config),
                Err(e) => {
                    eprintln!("Failed to read config file: {}", e);
                    return Err(e);
                }
            }
        } else {
            eprintln!("Config file not found: {:?}, using default config", path);
            FConfig::default()
        }
    } else {
        FConfig::default()
    };

    Ok(config)
}

fn get_config_path(args: &CliArgs) -> Option<PathBuf> {
    let path = {
        if args.config.is_some() {
            return Some(args.config.as_ref().unwrap().clone());
        }

        let mut pwd = current_dir().unwrap_or("/".into());
        // ./conf/replayer.toml
        pwd.push("conf");
        pwd.push("replayer");
        pwd.set_extension("toml");

        Some(pwd)
    };

    path
}

fn merge(binlog_config: &mut BinlogConfig, args: &CliArgs) -> CResult<bool> {
    // 合并主机配置: 命令行优先，其次配置文件，最后默认值
    if let Some(ref host) = args.host {
        binlog_config.set_host(Some(host.clone()));
    } else if !binlog_config.have_host() {
        binlog_config.set_host(Some(DEFAULT_BINLOG_HOST.to_string()));
    }

    // 合并端口配置: 命令行优先，其次配置文件，最后默认值
    if let Some(port) = args.port {
        binlog_config.set_port(Some(port));
    } else if !binlog_config.have_port() {
        binlog_config.set_port(Some(DEFAULT_BINLOG_PORT));
    }

    // 合并用户名配置
    if let Some(ref username) = args.username {
        binlog_config.username = username.clone();
    }

    // 合并密码配置
    if let Some(ref password) = args.password {
        binlog_config.password = password.clone();
    }

    // 合并读超时: 0 表示沿用驱动推导值
    binlog_config.read_timeout_millis = if args.read_timeout_ms > 0 {
        Some(args.read_timeout_ms)
    } else {
        None
    };

    // 合并主库心跳间隔: 0 表示禁用心跳与空闲存活检测
    binlog_config.heartbeat_interval_secs = Some(args.heartbeat_interval_secs);

    // 合并从库 server_id: 0 会导致主库按一次性 dump 处理，这里不允许为 0
    binlog_config.server_id = Some(if args.server_id == 0 {
        DEFAULT_BINLOG_SERVER_ID
    } else {
        args.server_id
    });

    // 合并 SSL: 命令行显式提供了 SSL 相关参数则覆盖配置文件，否则保留配置文件设置
    let ssl_from_cli = !args.ssl_mode.eq_ignore_ascii_case("DISABLED")
        || args.ssl_root_cert.is_some()
        || args.ssl_client_pkcs12.is_some()
        || args.ssl_client_pkcs12_password.is_some();
    if ssl_from_cli {
        // 尽早校验模式字符串，避免到建连阶段才报错
        SslMode::from_name(args.ssl_mode.as_str())?;

        let mut ssl = binlog_config.ssl.clone().unwrap_or_default();
        ssl.mode = Some(args.ssl_mode.clone());
        if let Some(path) = &args.ssl_root_cert {
            ssl.root_cert_path = Some(path.to_string_lossy().to_string());
        }
        if let Some(path) = &args.ssl_client_pkcs12 {
            ssl.client_pkcs12_path = Some(path.to_string_lossy().to_string());
        }
        if let Some(password) = &args.ssl_client_pkcs12_password {
            ssl.client_pkcs12_password = Some(password.clone());
        }
        binlog_config.ssl = Some(ssl);
    }

    Ok(true)
}

/// 显示启动横幅
fn print_banner(debug: bool) {
    let debug_flag = if debug { " [DEBUG]" } else { "" };

    eprintln!();
    eprintln!("╔╦╗╔═╗ ╔═╗╔╦╗╦  ");
    eprintln!(" ║ ╠═╣ ║   ║ ║  ");
    eprintln!(
        " ╩ ╩ ╩ ╚═╝ ╩ ╩═╝ Rust MySQL Binlog CLI v0.0.3{}",
        debug_flag
    );
    eprintln!();
}

/// 验证配置
fn validate_config(config: &BinlogConfig) -> CResult<()> {
    if config.username.is_empty() {
        return Err(common::err::decode_error::ReError::Error(
            "Username is required".to_string(),
        ));
    }

    if config.password.is_empty() {
        return Err(common::err::decode_error::ReError::Error(
            "Password is required".to_string(),
        ));
    }

    Ok(())
}

#[cfg(test)]
mod test {
    use clap::Parser;

    use common::config::BinlogConfig;

    use super::{merge, CliArgs};

    /// 配置文件里已指定的 host/port 不能被默认值覆盖
    /// (回归: 曾因 have_host/have_port 语义反转，导致配置端口被改写为 3306)
    #[test]
    fn test_merge_keeps_configured_host_and_port() {
        let args = CliArgs::parse_from(["binlog_cli"]);

        let mut config = BinlogConfig::default();
        config.set_host(Some("10.0.0.5".to_string()));
        config.set_port(Some(13308));

        merge(&mut config, &args).unwrap();

        assert_eq!("10.0.0.5", config.get_host());
        assert_eq!(13308, config.get_port());
    }

    /// 配置缺失时才回退到默认值
    #[test]
    fn test_merge_fills_defaults_when_absent() {
        let args = CliArgs::parse_from(["binlog_cli"]);

        let mut config = BinlogConfig::default();
        config.set_host(None);
        config.set_port(None);

        merge(&mut config, &args).unwrap();

        assert_eq!("127.0.0.1", config.get_host());
        assert_eq!(3306, config.get_port());
    }

    /// 命令行参数优先级高于配置文件
    #[test]
    fn test_merge_cli_overrides_config() {
        let args = CliArgs::parse_from(["binlog_cli", "--host", "192.168.1.9", "--port", "13309"]);

        let mut config = BinlogConfig::default();
        config.set_host(Some("10.0.0.5".to_string()));
        config.set_port(Some(13308));

        merge(&mut config, &args).unwrap();

        assert_eq!("192.168.1.9", config.get_host());
        assert_eq!(13309, config.get_port());
    }
}
