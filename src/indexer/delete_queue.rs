use std::ops::{DerefMut, Range};
use std::sync::{Arc, RwLock, Weak};

use super::operation::{AddOperation, DeleteOperation};
use super::stamper::Stamper;
use super::AddBatch;
use crate::query::Weight;
use crate::schema::document::Document;
use crate::Opstamp;

/// Pre-validated user operation for [`super::IndexWriter::run`], allowing query weights to be
/// compiled before acquiring the `DeleteQueue` lock or consuming opstamps.
pub(crate) enum PreparedUserOp<D> {
    Add(D),
    Delete(Box<dyn Weight>),
}

/// The DeleteQueue is similar in conceptually to a multiple
/// consumer single producer broadcast channel.
///
/// All consumer will receive all messages.
///
/// Consumer of the delete queue are holding a `DeleteCursor`,
/// which points to a specific place of the `DeleteQueue`.
///
/// New consumer can be created in two ways
/// - calling `delete_queue.cursor()` returns a cursor, that will include all future delete
///   operation (and some or none of the past operations... The client is in charge of checking the
///   opstamps.).
/// - cloning an existing cursor returns a new cursor, that is at the exact same position, and can
///   now advance independently from the original cursor.
#[derive(Default)]
struct InnerDeleteQueue {
    writer: Vec<DeleteOperation>,
    last_block: Weak<Block>,
}

/// The delete queue is a linked list storing delete operations.
///
/// Several consumers can hold a reference to it. Delete operations
/// get dropped/gc'ed when no more consumers are holding a reference
/// to them.
#[derive(Clone, Default)]
pub struct DeleteQueue {
    inner: Arc<RwLock<InnerDeleteQueue>>,
}

impl DeleteQueue {
    fn get_last_block(&self) -> Arc<Block> {
        {
            // try get the last block with simply acquiring the read lock.
            let rlock = self.inner.read().unwrap();
            if let Some(block) = rlock.last_block.upgrade() {
                return block;
            }
        }
        // It failed. Let's double check after acquiring the write, as someone could have called
        // `get_last_block` right after we released the rlock.
        let mut wlock = self.inner.write().unwrap();
        if let Some(block) = wlock.last_block.upgrade() {
            return block;
        }
        let block = Arc::new(Block {
            operations: Arc::new([]),
            next: NextBlock::from(self.clone()),
        });
        wlock.last_block = Arc::downgrade(&block);
        block
    }

    /// Creates a new cursor that makes it possible to
    /// consume future delete operations.
    ///
    /// Past delete operations are not accessible.
    pub fn cursor(&self) -> DeleteCursor {
        let last_block = self.get_last_block();
        let operations_len = last_block.operations.len();
        DeleteCursor {
            block: last_block,
            pos: operations_len,
        }
    }

    /// Atomically stamps and enqueues a query-based delete operation.
    ///
    /// Holding the write lock across `stamper.stamp()` and `push` guarantees:
    /// 1. Concurrent delete operations are enqueued in strict opstamp order.
    /// 2. Any consumer that observes an opstamp `T > op` (from `add_document`, `prepare_commit`,
    ///    etc.) and subsequently flushes `DeleteQueue` is guaranteed to observe `op`.
    pub(crate) fn push_operation(&self, stamper: &Stamper, target: Box<dyn Weight>) -> Opstamp {
        let mut wlock = self
            .inner
            .write()
            .expect("Failed to acquire write lock on delete queue writer");
        let opstamp = stamper.stamp();
        wlock.writer.push(DeleteOperation { opstamp, target });
        opstamp
    }

    /// Atomically stamps a batch of pre-validated user operations that contains at least one
    /// delete, enqueuing every delete under the write lock before releasing it and returning
    /// `(batch_opstamp, adds)`.
    pub(crate) fn push_batch<D: Document>(
        &self,
        stamper: &Stamper,
        prepared_ops: Vec<PreparedUserOp<D>>,
    ) -> (Opstamp, AddBatch<D>) {
        let count = prepared_ops.len() as u64;
        let mut wlock = self
            .inner
            .write()
            .expect("Failed to acquire write lock on delete queue writer");
        let Range { start, end } = stamper.stamps(count + 1u64);
        let batch_opstamp = end - 1;
        let mut adds = AddBatch::default();
        for (prepared_op, opstamp) in prepared_ops.into_iter().zip(start..batch_opstamp) {
            match prepared_op {
                PreparedUserOp::Delete(target) => {
                    wlock.writer.push(DeleteOperation { opstamp, target });
                }
                PreparedUserOp::Add(document) => {
                    adds.push(AddOperation { opstamp, document });
                }
            }
        }
        (batch_opstamp, adds)
    }

    // DeleteQueue is a linked list of blocks of
    // delete operations.
    //
    // Writing happens by simply appending to a vec.
    // `.flush()` takes this pending delete operations vec
    // creates a new read-only block from it,
    // and appends it to the linked list.
    //
    // `.flush()` happens when, for instance,
    // a consumer reaches the last read-only operations.
    // It then ask the delete queue if there happen to
    // be some unflushed operations.
    //
    fn flush(&self) -> Option<Arc<Block>> {
        let mut self_wlock = self
            .inner
            .write()
            .expect("Failed to acquire write lock on delete queue writer");

        if self_wlock.writer.is_empty() {
            return None;
        }

        let delete_operations = std::mem::take(&mut self_wlock.writer);

        let new_block = Arc::new(Block {
            operations: Arc::from(delete_operations.into_boxed_slice()),
            next: NextBlock::from(self.clone()),
        });

        self_wlock.last_block = Arc::downgrade(&new_block);
        Some(new_block)
    }
}

enum InnerNextBlock {
    Writer(DeleteQueue),
    Closed(Arc<Block>),
}

struct NextBlock(RwLock<InnerNextBlock>);

impl From<DeleteQueue> for NextBlock {
    fn from(delete_queue: DeleteQueue) -> NextBlock {
        NextBlock(RwLock::new(InnerNextBlock::Writer(delete_queue)))
    }
}

impl NextBlock {
    fn next_block(&self) -> Option<Arc<Block>> {
        {
            let next_read_lock = self
                .0
                .read()
                .expect("Failed to acquire write lock in delete queue");
            if let InnerNextBlock::Closed(ref block) = *next_read_lock {
                return Some(Arc::clone(block));
            }
        }
        let next_block;
        {
            let mut next_write_lock = self
                .0
                .write()
                .expect("Failed to acquire write lock in delete queue");
            match *next_write_lock {
                InnerNextBlock::Closed(ref block) => {
                    return Some(Arc::clone(block));
                }
                InnerNextBlock::Writer(ref writer) => match writer.flush() {
                    Some(flushed_next_block) => {
                        next_block = flushed_next_block;
                    }
                    None => {
                        return None;
                    }
                },
            }
            *next_write_lock.deref_mut() = InnerNextBlock::Closed(Arc::clone(&next_block));
            Some(next_block)
        }
    }
}

struct Block {
    operations: Arc<[DeleteOperation]>,
    next: NextBlock,
}

/// As we process delete operations, keeps track of our position.
#[derive(Clone)]
pub struct DeleteCursor {
    block: Arc<Block>,
    pos: usize,
}

impl DeleteCursor {
    /// Skips operations matching `predicate` (which must be monotonic: true for a prefix, false
    /// for the suffix) across blocks using block-level jumps and binary search.
    fn skip_while(&mut self, predicate: impl Fn(Opstamp) -> bool) {
        while self.load_block_if_required() {
            let remaining = &self.block.operations[self.pos..];
            if predicate(remaining.last().expect("block is non-empty").opstamp) {
                self.pos = self.block.operations.len();
            } else {
                self.pos += remaining.partition_point(|op| predicate(op.opstamp));
                break;
            }
        }
    }

    /// Skips operations and positions the cursor so that:
    /// - either all of the delete operations currently in the queue are consumed and the next get
    ///   will return `None`,
    /// - or the next get will return the first operation with an `opstamp >= target_opstamp`.
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn skip_to(&mut self, target_opstamp: Opstamp) {
        self.skip_while(|opstamp| opstamp < target_opstamp);
    }

    /// Skips operations and positions the cursor so that:
    /// - either all of the delete operations currently in the queue are consumed and the next get
    ///   will return `None`,
    /// - or the next get will return the first operation with an `opstamp > target_opstamp`.
    pub(crate) fn skip_through(&mut self, target_opstamp: Opstamp) {
        self.skip_while(|opstamp| opstamp <= target_opstamp);
    }

    /// If the current block has been entirely
    /// consumed, try to load the next one.
    ///
    /// Return `true`, if after this attempt,
    /// the cursor is on a block that has not
    /// been entirely consumed.
    /// Return `false`, if we have reached the end of the queue.
    fn load_block_if_required(&mut self) -> bool {
        if self.pos >= self.block.operations.len() {
            // we have consumed our operations entirely.
            // let's ask our writer if he has more for us.
            // self.go_next_block();
            match self.block.next.next_block() {
                Some(block) => {
                    self.block = block;
                    self.pos = 0;
                    true
                }
                None => false,
            }
        } else {
            true
        }
    }

    /// Advance to the next delete operation.
    /// Returns true if and only if there is such an operation.
    pub fn advance(&mut self) -> bool {
        if self.load_block_if_required() {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    /// Get the current delete operation.
    /// Calling `.get` does not advance the cursor.
    pub fn get(&mut self) -> Option<&DeleteOperation> {
        if self.load_block_if_required() {
            Some(&self.block.operations[self.pos])
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {

    use super::DeleteQueue;
    use crate::index::SegmentReader;
    use crate::indexer::stamper::Stamper;
    use crate::query::{Explanation, Scorer, Weight};
    use crate::{DocId, Score};

    struct DummyWeight;
    impl Weight for DummyWeight {
        fn scorer(&self, _reader: &SegmentReader, _boost: Score) -> crate::Result<Box<dyn Scorer>> {
            Err(crate::TantivyError::InternalError("dummy impl".to_owned()))
        }

        fn explain(&self, _reader: &SegmentReader, _doc: DocId) -> crate::Result<Explanation> {
            Err(crate::TantivyError::InternalError("dummy impl".to_owned()))
        }
    }

    #[test]
    fn test_deletequeue() {
        let delete_queue = DeleteQueue::default();
        let stamper = Stamper::new(1);

        assert_eq!(
            delete_queue.push_operation(&stamper, Box::new(DummyWeight)),
            1
        );
        assert_eq!(
            delete_queue.push_operation(&stamper, Box::new(DummyWeight)),
            2
        );

        let snapshot = delete_queue.cursor();
        {
            let mut operations_it = snapshot.clone();
            assert_eq!(operations_it.get().unwrap().opstamp, 1);
            operations_it.advance();
            assert_eq!(operations_it.get().unwrap().opstamp, 2);
            operations_it.advance();
            assert!(operations_it.get().is_none());
            operations_it.advance();

            let mut snapshot2 = delete_queue.cursor();
            assert!(snapshot2.get().is_none());
            assert_eq!(
                delete_queue.push_operation(&stamper, Box::new(DummyWeight)),
                3
            );
            assert_eq!(snapshot2.get().unwrap().opstamp, 3);
            assert_eq!(operations_it.get().unwrap().opstamp, 3);
            assert_eq!(operations_it.get().unwrap().opstamp, 3);
            operations_it.advance();
            assert!(operations_it.get().is_none());
            operations_it.advance();
        }
        {
            let mut operations_it = snapshot;
            assert_eq!(operations_it.get().unwrap().opstamp, 1);
            operations_it.advance();
            assert_eq!(operations_it.get().unwrap().opstamp, 2);
            operations_it.advance();
            assert_eq!(operations_it.get().unwrap().opstamp, 3);
            operations_it.advance();
            assert!(operations_it.get().is_none());
        }
    }

    #[test]
    fn test_deletequeue_skip_across_blocks() {
        let delete_queue = DeleteQueue::default();
        let stamper = Stamper::new(1);
        let base_cursor = delete_queue.cursor();

        // Block 1: opstamps 1, 2
        assert_eq!(
            delete_queue.push_operation(&stamper, Box::new(DummyWeight)),
            1
        );
        assert_eq!(
            delete_queue.push_operation(&stamper, Box::new(DummyWeight)),
            2
        );
        let mut flusher = base_cursor.clone();
        assert_eq!(flusher.get().unwrap().opstamp, 1);

        // Block 2: opstamps 3, 4, 5
        for expected in 3..=5 {
            assert_eq!(
                delete_queue.push_operation(&stamper, Box::new(DummyWeight)),
                expected
            );
        }

        let mut c1 = base_cursor.clone();
        c1.skip_to(2);
        assert_eq!(c1.get().unwrap().opstamp, 2);

        let mut c2 = base_cursor.clone();
        c2.skip_through(2);
        assert_eq!(c2.get().unwrap().opstamp, 3);

        let mut c3 = base_cursor.clone();
        c3.skip_through(4);
        assert_eq!(c3.get().unwrap().opstamp, 5);

        let mut c4 = base_cursor.clone();
        c4.skip_through(5);
        assert!(c4.get().is_none());

        let mut c5 = base_cursor;
        c5.skip_through(u64::MAX);
        assert!(c5.get().is_none());
    }
}
