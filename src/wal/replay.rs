//! Shared partitioning of decoded WAL batches during plaintext and sealed recovery.
//! Batches that exceed a fresh arena bypass the memtable and flush directly to L0,
//! matching the live commit path.

use std::sync::Arc;

use crate::batch::Batch;
use crate::memtable::{fresh_room, MemTable};
use crate::{Error, Result};

pub(crate) enum ReplayTable {
	Memory(Arc<MemTable>),
	Direct(Batch),
}

#[cfg(test)]
impl ReplayTable {
	pub(crate) fn expect_memory(&self) -> &Arc<MemTable> {
		match self {
			Self::Memory(table) => table,
			Self::Direct(_) => panic!("expected an in-memory replay table"),
		}
	}
}

pub(crate) type SegmentTables = Vec<(ReplayTable, u64)>;

pub(crate) struct Replay<F> {
	current: Option<Arc<MemTable>>,
	arena_size: usize,
	emit: F,
}

impl<F: FnMut(ReplayTable) -> Result<()>> Replay<F> {
	pub(crate) fn new(arena_size: usize, emit: F) -> Self {
		Self {
			current: None,
			arena_size,
			emit,
		}
	}

	pub(crate) fn push(&mut self, mut batch: Batch) -> Result<()> {
		let needed = batch.memtable_size_estimate();
		// fresh_room accounts for artmap's hard cap and reserved null region.
		// Never allocate a larger arena or split an atomic batch across tables.
		if needed > fresh_room(self.arena_size) {
			self.flush()?;
			return (self.emit)(ReplayTable::Direct(batch));
		}
		let current = self.current.get_or_insert_with(|| Arc::new(MemTable::new(self.arena_size)));
		match current.add_owned(&mut batch, needed) {
			Err(Error::ArenaFull) => {
				self.flush()?;
				let next = Arc::new(MemTable::new(self.arena_size));
				next.add_owned(&mut batch, needed)?;
				self.current = Some(next);
				Ok(())
			}
			result => result,
		}
	}

	fn flush(&mut self) -> Result<()> {
		if let Some(table) = self.current.take().filter(|t| !t.is_empty()) {
			(self.emit)(ReplayTable::Memory(table))?;
		}
		Ok(())
	}

	pub(crate) fn finish(mut self) -> Result<()> {
		self.flush()
	}
}

pub(crate) fn segment(
	tables: &mut SegmentTables,
	id: u64,
	size: usize,
) -> Replay<impl FnMut(ReplayTable) -> Result<()> + '_> {
	Replay::new(size, move |table| {
		tables.push((table, id));
		Ok(())
	})
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn exact_fit_and_one_byte_over_preserve_order_without_an_oversized_arena() {
		let size = 4096;
		let room = fresh_room(size);
		assert_eq!(fresh_room(usize::MAX), fresh_room(artmap::arena::MAX_ARENA_SIZE));
		let mut batch = Batch::new(1);
		batch.set(b"key".to_vec(), Vec::new(), 0).unwrap();
		let len = (room - batch.memtable_size_estimate()) as usize;
		batch.entries[0].value = Some(vec![1; len]);
		let mut tables = Vec::new();
		let mut replay = segment(&mut tables, 7, size);
		replay.push(batch.clone()).unwrap();
		batch.starting_seq_num = 2;
		batch.entries[0].value.as_mut().unwrap().push(2);
		replay.push(batch).unwrap();
		let mut last = Batch::new(3);
		last.set(b"key".to_vec(), vec![3], 0).unwrap();
		replay.push(last).unwrap();
		replay.finish().unwrap();
		let [(ReplayTable::Memory(first), 7), (ReplayTable::Direct(direct), 7), (ReplayTable::Memory(last), 7)] =
			&tables[..]
		else {
			panic!("unexpected replay partition")
		};
		assert_eq!(first.get(b"key", None).unwrap().1, vec![1; len]);
		assert_eq!(direct.starting_seq_num, 2);
		assert_eq!(direct.memtable_size_estimate(), room + 1);
		assert_eq!(last.get(b"key", None).unwrap().1, vec![3]);
	}
}
