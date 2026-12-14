//! Test helper utilities for LSM recovery integration tests

use std::io::{Seek, SeekFrom, Write};
use std::path::Path;

use sfs::{self as fs, OpenOptions};

use super::sfs;
use crate::batch::Batch;
use crate::wal::manager::Wal;
use crate::wal::replay::ReplayTable;
use crate::{LSMIterator, Tree};

pub struct RecoveryTestHelper;

impl RecoveryTestHelper {
	/// Count WAL files in directory
	pub fn count_wal_files(wal_dir: &Path) -> usize {
		if !sfs::exists(wal_dir) {
			return 0;
		}

		fs::read_dir(wal_dir)
			.ok()
			.map(|entries| {
				entries
					.filter_map(|e| e.ok())
					.filter(|e| {
						e.path()
							.extension()
							.and_then(|s| s.to_str())
							.map(|ext| ext == "wal")
							.unwrap_or(false)
					})
					.count()
			})
			.unwrap_or(0)
	}

	/// Count SST files in directory
	pub fn count_sst_files(sst_dir: &Path) -> usize {
		if !sfs::exists(sst_dir) {
			return 0;
		}

		fs::read_dir(sst_dir)
			.ok()
			.map(|entries| {
				entries
					.filter_map(|e| e.ok())
					.filter(|e| {
						e.path()
							.extension()
							.and_then(|s| s.to_str())
							.map(|ext| ext == "sst")
							.unwrap_or(false)
					})
					.count()
			})
			.unwrap_or(0)
	}

	/// Verify a key exists with expected value
	pub async fn verify_key(tree: &Tree, key: &str, expected_value: &str) {
		let txn = tree.begin().unwrap();
		let result = txn.get(key.as_bytes()).unwrap();
		assert!(result.is_some(), "Key '{}' should exist but was not found", key);
		assert_eq!(result.unwrap(), expected_value.as_bytes(), "Key '{}' has wrong value", key);
	}

	/// Get manifest log number (using internal access for testing)
	pub fn get_manifest_log_number(tree: &Tree) -> u64 {
		// Access through the deref'd inner Core fields
		tree.core.level_manifest.read().unwrap().get_log_number()
	}
}

/// Helper utilities for WAL recovery tests
pub struct WalTestHelper;

#[derive(Debug, Clone, Copy)]
pub enum CorruptionType {
	/// Insert random bytes at the corruption point
	RandomBytes,
	/// Truncate the file at the corruption point
	Truncate,
	/// Modify data to cause CRC mismatch
	CrcMismatch,
	/// Corrupt the record header (type, length, or CRC fields)
	HeaderCorruption,
}

impl WalTestHelper {
	/// Create N segments with specified number of entries per segment
	///
	/// # Arguments
	/// * `dir` - Directory to create WAL segments in
	/// * `entries_per_segment` - Number of entries for each segment
	/// * `starting_seq` - Starting sequence number
	///
	/// # Returns
	/// The final sequence number after all segments are created
	pub fn create_segments(dir: &Path, entries_per_segment: &[usize], starting_seq: u64) -> u64 {
		let mut wal = Wal::open(dir, super::tfs::wal_options_for(dir)).unwrap();
		let mut current_seq = starting_seq;

		for (seg_idx, &entry_count) in entries_per_segment.iter().enumerate() {
			if entry_count > 0 {
				let mut batch = Batch::new(current_seq);
				for i in 0..entry_count {
					let key = format!("seg{}_key{:04}", seg_idx, i);
					let value = format!("seg{}_value{:04}", seg_idx, i);
					batch.set(key.as_bytes().to_vec(), value.as_bytes().to_vec(), 0).unwrap();
					current_seq += 1;
				}
				wal.append(&batch.encode().unwrap()).unwrap();
			}

			// Rotate to next segment (except for last one)
			if seg_idx < entries_per_segment.len() - 1 {
				wal.rotate().unwrap();
			}
		}

		wal.close().unwrap();
		current_seq
	}

	/// Corrupt a segment at a specific offset percentage
	///
	/// # Arguments
	/// * `dir` - WAL directory
	/// * `segment_id` - Which segment to corrupt
	/// * `offset_percent` - Where to corrupt (0.0 to 1.0)
	/// * `corruption_type` - Type of corruption to apply
	pub fn corrupt_segment(
		dir: &Path,
		segment_id: u64,
		offset_percent: f64,
		corruption_type: CorruptionType,
	) {
		let segment_path = dir.join(format!("{:020}.wal", segment_id));

		if !sfs::exists(&segment_path) {
			panic!("Segment {} does not exist", segment_id);
		}

		let file_size = fs::metadata(&segment_path).unwrap().len();
		let corruption_offset = (file_size as f64 * offset_percent) as u64;

		match corruption_type {
			CorruptionType::RandomBytes => {
				let mut file =
					OpenOptions::new().read(true).write(true).open(&segment_path).unwrap();
				file.seek(SeekFrom::Start(corruption_offset)).unwrap();
				// Write random corrupted bytes
				let corrupt_data = vec![0xFF, 0xAA, 0x55, 0x00, 0xFF];
				file.write_all(&corrupt_data).unwrap();
			}
			CorruptionType::Truncate => {
				let file = OpenOptions::new().write(true).open(&segment_path).unwrap();
				file.set_len(corruption_offset).unwrap();
			}
			CorruptionType::CrcMismatch => {
				// Modify data bytes but not CRC
				let mut file =
					OpenOptions::new().read(true).write(true).open(&segment_path).unwrap();
				// Skip header to corrupt only data
				file.seek(SeekFrom::Start(corruption_offset + 7)).unwrap();
				file.write_all(&[0xFF, 0xAA]).unwrap();
			}
			CorruptionType::HeaderCorruption => {
				// Corrupt the record header
				let mut file =
					OpenOptions::new().read(true).write(true).open(&segment_path).unwrap();
				file.seek(SeekFrom::Start(corruption_offset)).unwrap();
				// Write an invalid record type
				file.write_all(&[3u8]).unwrap(); // Middle record at start
			}
		}
	}

	fn visit_keys(tables: &[(ReplayTable, u64)], mut visit: impl FnMut(&[u8])) {
		for (table, _) in tables {
			match table {
				ReplayTable::Direct(batch) => {
					for entry in &batch.entries {
						visit(&entry.key);
					}
				}
				ReplayTable::Memory(memtable) => {
					let mut iter = memtable.iter();
					let mut valid = iter.seek_first().unwrap();
					while valid {
						visit(iter.key().user_key());
						valid = iter.next().unwrap();
					}
				}
			}
		}
	}

	pub fn count_total_entries(tables: &[(ReplayTable, u64)]) -> usize {
		let mut count = 0;
		Self::visit_keys(tables, |_| count += 1);
		count
	}

	/// Verify total entry count across all replay outputs
	pub fn verify_total_entry_count(memtables: &[(ReplayTable, u64)], expected: usize) {
		let actual = Self::count_total_entries(memtables);
		assert_eq!(
			actual, expected,
			"Total entry count mismatch. Found: {}, Expected: {}",
			actual, expected
		);
	}

	/// Verify that all replay outputs together contain expected keys
	pub fn verify_entries_across_memtables(
		memtables: &[(ReplayTable, u64)],
		expected_keys: &[String],
	) {
		let mut found_keys = Vec::new();
		Self::visit_keys(memtables, |key| {
			found_keys.push(String::from_utf8(key.to_vec()).unwrap())
		});
		found_keys.sort();

		let mut expected_sorted = expected_keys.to_vec();
		expected_sorted.sort();

		assert_eq!(
			found_keys.len(),
			expected_sorted.len(),
			"Key count mismatch. Found: {}, Expected: {}",
			found_keys.len(),
			expected_sorted.len()
		);

		for (found, expected) in found_keys.iter().zip(expected_sorted.iter()) {
			assert_eq!(found, expected, "Key mismatch");
		}
	}

	/// Generate expected keys for a segment range
	pub fn generate_expected_keys(
		start_seg: usize,
		end_seg: usize,
		entries_per_segment: &[usize],
	) -> Vec<String> {
		let mut keys = Vec::new();
		for seg_idx in start_seg..=end_seg {
			if seg_idx < entries_per_segment.len() {
				let entry_count = entries_per_segment[seg_idx];
				for i in 0..entry_count {
					keys.push(format!("seg{}_key{:04}", seg_idx, i));
				}
			}
		}
		keys
	}
}
