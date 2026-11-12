use carpool::deduplicator::*;

use std::{
    marker::PhantomData,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
};

#[derive(Default, Clone)]
struct Counter<T> {
    counter: Arc<AtomicUsize>,
    t: PhantomData<T>,
}

impl<T> Counter<T> {
    fn count(&self) -> usize {
        self.counter.load(Relaxed)
    }
}

impl<T> Fetcher for Counter<T>
where
    T: Send + Sync,
{
    type Input = T;
    type Output = T;

    async fn fetch(&self, input: Self::Input) -> Self::Output {
        self.counter.fetch_add(1, Relaxed);
        input
    }
}

#[tokio::test]
async fn single_simple_call() {
    let counter = Counter::default();
    let deduplicator = Deduplicator::new(counter.clone());

    let output = deduplicator.call(11).await.unwrap();

    assert_eq!(output, 11);
    assert_eq!(counter.count(), 1);
}

#[tokio::test]
async fn multiple_call_with_differed_inputs() {
    let counter = Counter::default();
    let deduplicator = Deduplicator::new(counter.clone());

    let results = tokio::try_join!(
        deduplicator.call(1),
        deduplicator.call(2),
        deduplicator.call(3),
        deduplicator.call(4),
        deduplicator.call(5),
    )
    .unwrap();

    assert_eq!(results, (1, 2, 3, 4, 5));
    assert_eq!(counter.count(), 5);
}
