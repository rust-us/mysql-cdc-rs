#[cfg(test)]
mod test {
    use common::log::tracing_factory::TracingFactory;
    use tracing::debug;

    #[test]
    fn test() {
        TracingFactory::init_log(true);

        debug!("test");
    }
}
