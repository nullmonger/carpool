#[derive(Debug)]
pub struct Error;

pub trait Fetcher {
    type Input;
    type Output;

    fn fetch(&self, input: Self::Input) -> impl Future<Output = Self::Output> + Send;
}

pub struct Deduplicator<F> {
    fetcher: F,
}

impl<F> Deduplicator<F>
where
    F: Fetcher,
{
    pub fn new(fetcher: F) -> Self {
        Self { fetcher }
    }

    pub async fn call(&self, input: F::Input) -> Result<F::Output, Error> {
        Ok(self.fetcher.fetch(input).await)
    }
}
