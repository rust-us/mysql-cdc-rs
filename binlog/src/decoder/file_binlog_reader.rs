use crate::decoder::binlog_decoder::BinlogReader;
use crate::decoder::event_decoder::LogEventDecoder;
use crate::events::binlog_event::BinlogEvent;
use crate::events::event_header::{Header, HEADER_LEN};
use crate::events::log_context::{ILogContext, LogContext, LogContextRef};
use crate::events::log_position::LogFilePosition;
use crate::events::protocol::format_description_log_event::LOG_EVENT_HEADER_LEN;
use common::binlog::PAYLOAD_BUFFER_SIZE;
use common::err::decode_error::ReError;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::fs::File;
use std::io::{ErrorKind, Read};
use std::path::Path;
use std::rc::Rc;

/// Reads binlog events from a stream.
#[derive(Debug)]
pub struct FileBinlogReader {
    stream: File,

    skip_magic_buffer: bool,

    /// stream 与 source_bytes 的解析器
    decoder: LogEventDecoder,

    context: LogContextRef,

    /// stream 与 source_bytes 加载的缓冲区。 在一次BinlogReader中会被多次复用
    payload_buffer: Vec<u8>,

    eof: bool,
}

impl BinlogReader<File, (Header, BinlogEvent)> for FileBinlogReader {
    #[inline]
    fn new(context: LogContextRef, skip_magic_buffer: bool) -> Result<Self, ReError>
    where
        Self: Sized,
    {
        let none = File::create(Path::new("tmp")).unwrap();

        Ok(Self {
            stream: none,
            // is_symlink: false,
            skip_magic_buffer,
            decoder: LogEventDecoder::new().unwrap(),
            payload_buffer: vec![0; PAYLOAD_BUFFER_SIZE],
            context: context.clone(),
            eof: false,
        })
    }

    #[inline]
    fn new_without_context(skip_magic_buffer: bool) -> Result<(Self, LogContextRef), ReError> {
        let _context: LogContext = LogContext::new(LogFilePosition::new("test_demo"));
        let context = Rc::new(RefCell::new(_context));

        let rs = BinlogReader::new(context.clone(), skip_magic_buffer).unwrap();

        Ok((rs, context))
    }

    #[inline]
    fn read_events(
        &mut self,
        mut source: File,
    ) -> Box<dyn Iterator<Item = Result<(Header, BinlogEvent), ReError>>> {
        if !self.skip_magic_buffer {
            // Parse magic
            let mut magic_buffer = vec![0; HEADER_LEN as usize];
            // read exactly HEADER_LEN bytes
            source.read_exact(&mut magic_buffer).unwrap();
            let (i, _) = Header::check_start(magic_buffer.as_slice()).unwrap();
            self.skip_magic_buffer = true;
            assert_eq!(i.len(), 0);
        }

        self.stream = source.try_clone().unwrap();

        Box::new(FileBinlogReaderIterator {
            index: 0,
            stream: source,
            skip_magic_buffer: self.skip_magic_buffer,
            decoder: self.decoder.clone(),
            context: self.context.clone(),
            payload_buffer: self.payload_buffer.clone(),
            eof: self.eof,
            pending: VecDeque::new(),
        })
    }

    #[inline]
    fn get_context(&self) -> LogContextRef {
        self.context.clone()
    }
}

struct FileBinlogReaderIterator {
    index: usize,

    stream: File,

    #[allow(dead_code)]
    skip_magic_buffer: bool,

    /// stream 与 source_bytes 的解析器
    decoder: LogEventDecoder,

    context: LogContextRef,

    /// stream 与 source_bytes 加载的缓冲区。 在一次BinlogReader中会被多次复用
    payload_buffer: Vec<u8>,

    eof: bool,

    /// `TRANSACTION_PAYLOAD_EVENT` 展开出的待交付事件
    /// (其 header 沿用外层压缩事务事件，文件读取器不承载事务位置语义)
    pending: VecDeque<(Header, BinlogEvent)>,
}

impl FileBinlogReaderIterator {
    fn read_event(&mut self) -> Result<(Header, BinlogEvent), ReError> {
        // Parse header
        let mut header_buffer = [0; LOG_EVENT_HEADER_LEN as usize];
        self.stream.read_exact(&mut header_buffer)?;
        let header = Header::parse_v4_header(&header_buffer, self.context.clone()).unwrap();
        let header_ref = Rc::new(RefCell::new(header.clone()));

        // parser payload
        let payload_length = header.get_event_length() as usize - LOG_EVENT_HEADER_LEN as usize;

        let binlog_event = if payload_length > PAYLOAD_BUFFER_SIZE {
            // 事件payload大小超过缓冲buffer，直接以事件payload大小分配新字节数组，用于读取事件的完整大小
            let mut full_packet: Vec<u8> = vec![0; payload_length];
            self.stream.read_exact(&mut full_packet)?;

            self.decoder
                .event_parse(&full_packet, header_ref, self.context.clone())?
        } else {
            // 从缓冲区中取空字节数组，用于读取事件的完整大小
            let slice = &mut self.payload_buffer[0..payload_length];
            self.stream.read_exact(slice)?;

            self.decoder
                .event_parse(slice, header_ref, self.context.clone())?
        };

        // 压缩事务展开出的其余事件排入队列，由 next() 依次交付
        while let Some(pending) = self.decoder.pop_pending_event() {
            self.pending.push_back((header.clone(), pending));
        }

        Ok((header, binlog_event))
    }
}

impl Iterator for FileBinlogReaderIterator {
    type Item = Result<(Header, BinlogEvent), ReError>;

    fn next(&mut self) -> Option<Self::Item> {
        // 压缩事务展开出的后续事件优先交付
        if let Some(pending) = self.pending.pop_front() {
            return Some(Ok(pending));
        }

        let result = self.read_event();

        return match result {
            Err(error) => {
                if let ReError::IoError(io_error) = &error {
                    // 文件读到了最后, is IoError(Error { kind: UnexpectedEof, message: "failed to fill whole buffer" })
                    if let ErrorKind::UnexpectedEof = io_error.kind() {
                        self.eof = true;
                        None
                    } else {
                        Some(Err(error))
                    }
                } else {
                    Some(Err(error))
                }
            }
            Ok((header, event)) => {
                self.index += 1;
                self.context.borrow_mut().add_log_stat(event.len() as usize);

                Some(Ok((header, event)))
            }
        };
    }
}
