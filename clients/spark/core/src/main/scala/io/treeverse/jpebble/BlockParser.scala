package io.treeverse.jpebble

// The Block-Based RocksDB SSTable format is described in
// https://github.com/facebook/rocksdb/wiki/Rocksdb-BlockBasedTable-Format

case class BlockHandle(offset: Long, size: Long)

case class IndexBlockHandles(metaIndex: BlockHandle, index: BlockHandle)

/**
 * A wrapper for Iterator that counts calls to next.
 *
 * Iterator.zipWithIndex is not a good substitute, because it requires an
 * extra call to Iterator.next -- which fails if the iterator is done and
 * will also prevent the next parser from running..
 */
class CountedIterator[T](it: Iterator[T]) extends Iterator[T] {
  var count = 0

  def hasNext() = it.hasNext
  def next(): T = {
    count += 1
    it.next()
  }
}

case class Entry(key: Array[Byte], value: Array[Byte])

/**
 * Iterator over elements of an index block.  No "random" (O(log n)) access
 * provided, just iteration over keys and values.
 */
class IndexBlockIterator(it: Iterator[Byte]) extends Iterator[Entry] {
  // Format is documented in the source code,
  // https://github.com/facebook/rocksdb/blob/74b7c0d24997e12482105c09b47c7223e7b75b96/table/block_based/block_builder.cc#L10-L32
  //
  // Specifically this quote:
  //
  // An entry for a particular key-value pair has the form:
  //     shared_bytes: varint32
  //     unshared_bytes: varint32
  //     value_length: varint32
  //     key_delta: char[unshared_bytes]
  //     value: char[value_length]
  // shared_bytes == 0 for restart points.

  var lastKey = Array[Byte]()

  override def hasNext = it.hasNext

  override def next(): Entry = {
    val sharedBytesSize = BlockParser.readSignedVarLong(it)
    val unsharedBytesSize = BlockParser.readSignedVarLong(it)
    val valueSize = BlockParser.readSignedVarLong(it)
    lastKey =
      // BUG(ariels): no support for Long sizes.  Not very useful in an SSTable (but possible).
      lastKey.slice(0, sharedBytesSize.toInt) ++ BlockParser.readBytes(it, unsharedBytesSize)
    Entry(lastKey, BlockParser.readBytes(it, valueSize))
  }
}

object BlockParser {
  val footerLength = 48
  // Support (only) the non-legacy format.
  val footerMagic = Seq(0xf7, 0xcf, 0xf4, 0x85, 0xb7, 0x41, 0xe2, 0x88).map(_.toByte)

  def readEnd(bytes: Iterator[Byte]) =
    if (bytes.hasNext) throw new IllegalArgumentException("Input too long")

  def readMagic(bytes: Iterator[Byte]) = {
    val isMatch = bytes.zip(BlockParser.footerMagic.iterator)
      .filter({ case ((a, b)) => a != b })
      .isEmpty
    if (!isMatch) {
      throw new IllegalArgumentException("Bad magic")
    }
  }

  def readInt32(bytes: Iterator[Byte]): Int =
    // RocksDB format is little-endian.  And Scala applies functions
    // left-to-right, so the first Seq.next call really executes first.
    //
    // (To get "unsigned" (-ish) byte values, take a bitwise AND with the
    // Int 0xFF.  That widens to Int but prevents sign extension.  Languages
    // without unsigned integer types are so much fun.)
    ((bytes.next() & 0xff) + 256L * (
      (bytes.next() & 0xff) + 256L * (
        (bytes.next() & 0xff) + 256L * (bytes.next() & 0xff))
      )
    ).toInt

  def readUnsignedVarLong(bytes: Iterator[Byte]) = {
    val (continuedBytes, rest) = bytes.span((b: Byte) => (b & 0x80L) != 0)
    val (i, v) = continuedBytes
      .foldLeft((0, 0L))(
        { case ((i, v), b) => (i + 7, v | (b & 0x7f).toLong << i) }
      )
    if (i > 63) throw new IllegalArgumentException("Variable length quantity is too long")
    v | (rest.next.toLong << i)
  }

  def readSignedVarLong(bytes: Iterator[Byte]): Long = {
      val raw = readUnsignedVarLong(bytes)
      // This undoes the trick in writeSignedVarLong()
      val temp = (((raw << 63) >> 63) ^ raw) >> 1
      // This extra step lets us deal with the largest signed values by treating
      // negative results from read unsigned methods as like unsigned values
      // Must re-flip the top bit if the original read value had it set.
      temp ^ (raw & (1L << 63))
  }

  def readBytes(bytes: Iterator[Byte], size: Long) =
    // BUG(ariels): no support for Long sizes.  Not very useful in an SSTable (but possible).
    bytes.take(size.toInt).toArray

  def readBlockHandle(bytes: Iterator[Byte]) =
    new BlockHandle(readSignedVarLong(bytes), readSignedVarLong(bytes))

  def readFooter(bytes: Iterator[Byte]): IndexBlockHandles = {
    val countedBytes = new CountedIterator(bytes)
    val ret = new IndexBlockHandles(readBlockHandle(countedBytes), readBlockHandle(countedBytes))
    val skip = BlockParser.footerLength - countedBytes.count
    if (skip < 0) {
      throw new IllegalArgumentException("[I] Footer overflow (bad varint parser?)")
    }

    bytes.take(skip)
    readMagic(bytes)

    ret
  }

  def parseIndexBlock(block: IndexedSeq[Byte]): Iterator[Entry] = {
    // Ignore block trailer, documented in the source code
    // https://github.com/facebook/rocksdb/blob/74b7c0d24997e12482105c09b47c7223e7b75b96/table/block_based/block_builder.cc#L29-L32
    //
    // by:
    //
    // The trailer of the block has the form:
    //     restarts: uint32[num_restarts]
    //     num_restarts: uint32
    // restarts[i] contains the offset within the block of the ith restart point.
    val numRestarts = readInt32(block.view(block.length - 4, block.length).iterator)
    val blockWithoutTrailer = block.view(0, block.length - 4 * (numRestarts + 1))
    new IndexBlockIterator(blockWithoutTrailer.iterator)
  }
}
