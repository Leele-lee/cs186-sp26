package edu.berkeley.cs186.database.recovery;

import edu.berkeley.cs186.database.Transaction;
import edu.berkeley.cs186.database.common.Pair;
import edu.berkeley.cs186.database.concurrency.DummyLockContext;
import edu.berkeley.cs186.database.io.DiskSpaceManager;
import edu.berkeley.cs186.database.memory.BufferManager;
import edu.berkeley.cs186.database.memory.Page;
import edu.berkeley.cs186.database.recovery.records.*;
//import jdk.jpackage.internal.Log;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

/**
 * Implementation of ARIES.
 */
public class ARIESRecoveryManager implements RecoveryManager {
    // Disk space manager.
    DiskSpaceManager diskSpaceManager;
    // Buffer manager.
    BufferManager bufferManager;

    // Function to create a new transaction for recovery with a given
    // transaction number.
    private Function<Long, Transaction> newTransaction;

    // Log manager
    LogManager logManager;
    // Dirty page table (page number -> recLSN).
    Map<Long, Long> dirtyPageTable = new ConcurrentHashMap<>();
    // Transaction table (transaction number -> entry).
    Map<Long, TransactionTableEntry> transactionTable = new ConcurrentHashMap<>();
    // true if redo phase of restart has terminated, false otherwise. Used
    // to prevent DPT entries from being flushed during restartRedo.
    boolean redoComplete;

    public ARIESRecoveryManager(Function<Long, Transaction> newTransaction) {
        this.newTransaction = newTransaction;
    }

    /**
     * Initializes the log; only called the first time the database is set up.
     * The master record should be added to the log, and a checkpoint should be
     * taken.
     */
    @Override
    public void initialize() {
        this.logManager.appendToLog(new MasterLogRecord(0));
        this.checkpoint();
    }

    /**
     * Sets the buffer/disk managers. This is not part of the constructor
     * because of the cyclic dependency between the buffer manager and recovery
     * manager (the buffer manager must interface with the recovery manager to
     * block page evictions until the log has been flushed, but the recovery
     * manager needs to interface with the buffer manager to write the log and
     * redo changes).
     * @param diskSpaceManager disk space manager
     * @param bufferManager buffer manager
     */
    @Override
    public void setManagers(DiskSpaceManager diskSpaceManager, BufferManager bufferManager) {
        this.diskSpaceManager = diskSpaceManager;
        this.bufferManager = bufferManager;
        this.logManager = new LogManager(bufferManager);
    }

    // Forward Processing //////////////////////////////////////////////////////

    /**
     * Called when a new transaction is started.
     *
     * The transaction should be added to the transaction table.
     *
     * @param transaction new transaction
     */
    @Override
    public synchronized void startTransaction(Transaction transaction) {
        this.transactionTable.put(transaction.getTransNum(), new TransactionTableEntry(transaction));
    }

    /**
     * Called when a transaction is about to start committing.
     *
     * A commit record should be appended, the log should be flushed,
     * and the transaction table and the transaction status should be updated.
     *
     * @param transNum transaction being committed
     * @return LSN of the commit record
     */
    @Override
    public long commit(long transNum) {
        // TODO(proj5): implement
        TransactionTableEntry transactionEntry = transactionTable.get(transNum);
        assert (transactionEntry != null);

        long prevLSN = transactionEntry.lastLSN;
        LogRecord record = new CommitTransactionLogRecord(transNum, prevLSN);
        long LSN = logManager.appendToLog(record);

        // update lastLSN
        transactionEntry.lastLSN = LSN;

        // update transaction table and transaction status
        Transaction transx = transactionEntry.transaction;
        assert(transx.getStatus() == Transaction.Status.RUNNING);
        transx.setStatus(Transaction.Status.COMMITTING);

        // flush log
        logManager.flushToLSN(LSN);

        return LSN;
    }

    /**
     * Called when a transaction is set to be aborted.
     *
     * An abort record should be appended, and the transaction table and
     * transaction status should be updated. Calling this function should not
     * perform any rollbacks.
     *
     * @param transNum transaction being aborted
     * @return LSN of the abort record
     */
    @Override
    public long abort(long transNum) {
        // TODO(proj5): implement
        // get the transaction entry from transaction table
        TransactionTableEntry transactionEntry = transactionTable.get(transNum);
        assert (transactionEntry != null);

        // build abort log record and append it
        long prevLSN = transactionEntry.lastLSN;
        LogRecord record = new AbortTransactionLogRecord(transNum, prevLSN);
        long LSN = logManager.appendToLog(record);

        // update lastLSN to new record LSN
        transactionEntry.lastLSN = LSN;

        // update transaction's status from running to aborting
        Transaction transx = transactionEntry.transaction;
        assert(transx.getStatus() == Transaction.Status.RUNNING);

        transx.setStatus(Transaction.Status.ABORTING);

        //logManager.flushToLSN(LSN);

        return LSN;
    }

    /**
     * Called when a transaction is cleaning up; this should roll back
     * changes if the transaction is aborting (see the rollbackToLSN helper
     * function below).
     *
     * Any changes that need to be undone should be undone, the transaction should
     * be removed from the transaction table, the end record should be appended,
     * and the transaction status should be updated.
     *
     * @param transNum transaction to end
     * @return LSN of the end record
     */
    @Override
    public long end(long transNum) {
        // TODO(proj5): implement
        // 1. get the transaction entry and correspond log and LSN
        TransactionTableEntry transactionEntry = transactionTable.get(transNum);
        assert(transactionEntry != null);

        // 2. check the transaction's status, if is abort, should roll back
        // until to 0 LSN
        Transaction transx = transactionEntry.transaction;
        if (transx.getStatus() == Transaction.Status.ABORTING
                || transx.getStatus() == Transaction.Status.RECOVERY_ABORTING) {
            this.rollbackToLSN(transNum, 0L);
        }

        // 3. build a new end record and append log, and update last LSN
        long prevLSN = transactionEntry.lastLSN;
        LogRecord record = new EndTransactionLogRecord(transNum, prevLSN);

        long LSN = logManager.appendToLog(record);

        transactionEntry.lastLSN = LSN;

        // 4. update the status to complete
        transx.setStatus(Transaction.Status.COMPLETE);

        // 5. the transaction should be removed from transaction table
        transactionTable.remove(transNum);

        return LSN;
    }

    /**
     * Recommended helper function: performs a rollback of all of a
     * transaction's actions, up to (but not including) a certain LSN.
     * Starting with the LSN of the most recent record that hasn't been undone:
     * - while the current LSN is greater than the LSN we're rolling back to:
     *    - if the record at the current LSN is undoable:
     *       - Get a compensation log record (CLR) by calling undo on the record
     *       - Append the CLR
     *       - Call redo on the CLR to perform the undo
     *    - update the current LSN to that of the next record to undo
     *
     * Note above that calling .undo() on a record does not perform the undo, it
     * just creates the compensation log record.
     *
     * @param transNum transaction to perform a rollback for
     * @param LSN LSN to which we should rollback
     */
    private void rollbackToLSN(long transNum, long LSN) {
        TransactionTableEntry transactionEntry = transactionTable.get(transNum);
        LogRecord lastRecord = logManager.fetchLogRecord(transactionEntry.lastLSN);
        long lastRecordLSN = lastRecord.getLSN();
        // Small optimization: if the last record is a CLR we can start rolling
        // back from the next record that hasn't yet been undone.
        long currentLSN = lastRecord.getUndoNextLSN().orElse(lastRecordLSN);
        // TODO(proj5) implement the rollback logic described above
        System.out.println("=== 🐞 开始 Rollback，事务: " + transNum + ", 起始 currentLSN: " + currentLSN);

        // while loop until to a LSN(not including)
        while (currentLSN > LSN) {
            // 1. check current log is undoable or not
            LogRecord currentLog = logManager.fetchLogRecord(currentLSN);
            System.out.println("正在处理 LSN: " + currentLSN + ", 类型: " + currentLog.type
                    + ", 是否可撤销: " + currentLog.isUndoable());

            if (currentLog.isUndoable()) {
                // 2. if undoable, get CLR by calling undo on the record
                LogRecord clr = currentLog.undo(transactionEntry.lastLSN);
                // 3. append the CLR
                // 4. update transaction table's lastLSN
                long crlLSN = logManager.appendToLog(clr);
                transactionEntry.lastLSN = crlLSN;

                System.out.println(" -> 成功生成 CLR，新 CLR LSN: " + crlLSN);

                // 5.call redo on the CLR to perform the undo
                clr.redo(this, diskSpaceManager, bufferManager);
            }
            currentLSN = currentLog.getUndoNextLSN().orElse(currentLog.getPrevLSN().orElse(-1L));

            System.out.println(" -> 下一步的 currentLSN: " + currentLSN);
        }
        System.out.println("=== 🐞 Rollback 结束 ===");
    }

    /**
     * Called before a page is flushed from the buffer cache. This
     * method is never called on a log page.
     *
     * The log should be as far as necessary.
     *
     * @param pageLSN pageLSN of page about to be flushed
     */
    @Override
    public void pageFlushHook(long pageLSN) {
        logManager.flushToLSN(pageLSN);
    }

    /**
     * Called when a page has been updated on disk.
     *
     * As the page is no longer dirty, it should be removed from the
     * dirty page table.
     *
     * @param pageNum page number of page updated on disk
     */
    @Override
    public void diskIOHook(long pageNum) {
        if (redoComplete) dirtyPageTable.remove(pageNum);
    }

    /**
     * Called when a write to a page happens.
     *
     * This method is never called on a log page. Arguments to the before and after params
     * are guaranteed to be the same length.
     *
     * The appropriate log record should be appended, and the transaction table
     * and dirty page table should be updated accordingly.
     *
     * @param transNum transaction performing the write
     * @param pageNum page number of page being written
     * @param pageOffset offset into page where write begins
     * @param before bytes starting at pageOffset before the write
     * @param after bytes starting at pageOffset after the write
     * @return LSN of last record written to log
     */
    @Override
    public long logPageWrite(long transNum, long pageNum, short pageOffset, byte[] before,
                             byte[] after) {
        assert (before.length == after.length);
        assert (before.length <= BufferManager.EFFECTIVE_PAGE_SIZE / 2);
        // TODO(proj5): implement
        // 1. get transaction entry
        TransactionTableEntry transactionEntry = transactionTable.get(transNum);
        assert (transactionEntry != null);

        // 2. build a new logPageWrite log, append to logs, update transaction table's
        // lastLSN
        long prevLSN = transactionEntry.lastLSN;
        LogRecord record = new UpdatePageLogRecord(transNum, pageNum, prevLSN, pageOffset, before, after);

        long LSN = logManager.appendToLog(record);

        transactionEntry.lastLSN = LSN;

        // 3. update page's pageLSN(the LSN of the log we just build)
        // first get the page
        Page page = bufferManager.fetchPage(new DummyLockContext(), pageNum);
        // then set the pageLSN
        try {
            page.setPageLSN(LSN);
        } finally {
            page.unpin();
        }

        // 4. update DPT
        dirtyPage(pageNum, LSN);

        return LSN;
    }

    /**
     * Called when a new partition is allocated. A log flush is necessary,
     * since changes are visible on disk immediately after this returns.
     *
     * This method should return -1 if the partition is the log partition.
     *
     * The appropriate log record should be appended, and the log flushed.
     * The transaction table should be updated accordingly.
     *
     * @param transNum transaction requesting the allocation
     * @param partNum partition number of the new partition
     * @return LSN of record or -1 if log partition
     */
    @Override
    public long logAllocPart(long transNum, int partNum) {
        // Ignore if part of the log.
        if (partNum == 0) return -1L;
        TransactionTableEntry transactionEntry = transactionTable.get(transNum);
        assert (transactionEntry != null);

        long prevLSN = transactionEntry.lastLSN;
        LogRecord record = new AllocPartLogRecord(transNum, partNum, prevLSN);
        long LSN = logManager.appendToLog(record);
        // Update lastLSN
        transactionEntry.lastLSN = LSN;
        // Flush log
        logManager.flushToLSN(LSN);
        return LSN;
    }

    /**
     * Called when a partition is freed. A log flush is necessary,
     * since changes are visible on disk immediately after this returns.
     *
     * This method should return -1 if the partition is the log partition.
     *
     * The appropriate log record should be appended, and the log flushed.
     * The transaction table should be updated accordingly.
     *
     * @param transNum transaction requesting the partition be freed
     * @param partNum partition number of the partition being freed
     * @return LSN of record or -1 if log partition
     */
    @Override
    public long logFreePart(long transNum, int partNum) {
        // Ignore if part of the log.
        if (partNum == 0) return -1L;

        TransactionTableEntry transactionEntry = transactionTable.get(transNum);
        assert (transactionEntry != null);

        long prevLSN = transactionEntry.lastLSN;
        LogRecord record = new FreePartLogRecord(transNum, partNum, prevLSN);
        long LSN = logManager.appendToLog(record);
        // Update lastLSN
        transactionEntry.lastLSN = LSN;
        // Flush log
        logManager.flushToLSN(LSN);
        return LSN;
    }

    /**
     * Called when a new page is allocated. A log flush is necessary,
     * since changes are visible on disk immediately after this returns.
     *
     * This method should return -1 if the page is in the log partition.
     *
     * The appropriate log record should be appended, and the log flushed.
     * The transaction table should be updated accordingly.
     *
     * @param transNum transaction requesting the allocation
     * @param pageNum page number of the new page
     * @return LSN of record or -1 if log partition
     */
    @Override
    public long logAllocPage(long transNum, long pageNum) {
        // Ignore if part of the log.
        if (DiskSpaceManager.getPartNum(pageNum) == 0) return -1L;

        TransactionTableEntry transactionEntry = transactionTable.get(transNum);
        assert (transactionEntry != null);

        long prevLSN = transactionEntry.lastLSN;
        LogRecord record = new AllocPageLogRecord(transNum, pageNum, prevLSN);
        long LSN = logManager.appendToLog(record);
        // Update lastLSN
        transactionEntry.lastLSN = LSN;
        // Flush log
        logManager.flushToLSN(LSN);
        return LSN;
    }

    /**
     * Called when a page is freed. A log flush is necessary,
     * since changes are visible on disk immediately after this returns.
     *
     * This method should return -1 if the page is in the log partition.
     *
     * The appropriate log record should be appended, and the log flushed.
     * The transaction table should be updated accordingly.
     *
     * @param transNum transaction requesting the page be freed
     * @param pageNum page number of the page being freed
     * @return LSN of record or -1 if log partition
     */
    @Override
    public long logFreePage(long transNum, long pageNum) {
        // Ignore if part of the log.
        if (DiskSpaceManager.getPartNum(pageNum) == 0) return -1L;

        TransactionTableEntry transactionEntry = transactionTable.get(transNum);
        assert (transactionEntry != null);

        long prevLSN = transactionEntry.lastLSN;
        LogRecord record = new FreePageLogRecord(transNum, pageNum, prevLSN);
        long LSN = logManager.appendToLog(record);
        // Update lastLSN
        transactionEntry.lastLSN = LSN;
        dirtyPageTable.remove(pageNum);
        // Flush log
        logManager.flushToLSN(LSN);
        return LSN;
    }

    /**
     * Creates a savepoint for a transaction. Creating a savepoint with
     * the same name as an existing savepoint for the transaction should
     * delete the old savepoint.
     *
     * The appropriate LSN should be recorded so that a partial rollback
     * is possible later.
     *
     * @param transNum transaction to make savepoint for
     * @param name name of savepoint
     */
    @Override
    public void savepoint(long transNum, String name) {
        TransactionTableEntry transactionEntry = transactionTable.get(transNum);
        assert (transactionEntry != null);
        transactionEntry.addSavepoint(name);
    }

    /**
     * Releases (deletes) a savepoint for a transaction.
     * @param transNum transaction to delete savepoint for
     * @param name name of savepoint
     */
    @Override
    public void releaseSavepoint(long transNum, String name) {
        TransactionTableEntry transactionEntry = transactionTable.get(transNum);
        assert (transactionEntry != null);
        transactionEntry.deleteSavepoint(name);
    }

    /**
     * Rolls back transaction to a savepoint.
     *
     * All changes done by the transaction since the savepoint should be undone,
     * in reverse order, with the appropriate CLRs written to log. The transaction
     * status should remain unchanged.
     *
     * @param transNum transaction to partially rollback
     * @param name name of savepoint
     */
    @Override
    public void rollbackToSavepoint(long transNum, String name) {
        TransactionTableEntry transactionEntry = transactionTable.get(transNum);
        assert (transactionEntry != null);

        // All of the transaction's changes strictly after the record at LSN should be undone.
        long savepointLSN = transactionEntry.getSavepoint(name);

        // TODO(proj5): implement
        rollbackToLSN(transNum, savepointLSN);

        return;
    }

    /**
     * Create a checkpoint.
     *
     * First, a begin checkpoint record should be written.
     *
     * Then, end checkpoint records should be filled up as much as possible first
     * using recLSNs from the DPT, then status/lastLSNs from the transactions
     * table, and written when full (or when nothing is left to be written).
     * You may find the method EndCheckpointLogRecord#fitsInOneRecord here to
     * figure out when to write an end checkpoint record.
     *
     * Finally, the master record should be rewritten with the LSN of the
     * begin checkpoint record.
     */
    @Override
    public synchronized void checkpoint() {
        // Create begin checkpoint log record and write to log
        LogRecord beginRecord = new BeginCheckpointLogRecord();
        long beginLSN = logManager.appendToLog(beginRecord);

        Map<Long, Long> chkptDPT = new HashMap<>();
        Map<Long, Pair<Transaction.Status, Long>> chkptTxnTable = new HashMap<>();

        // TODO(proj5): generate end checkpoint record(s) for DPT and transaction table
        // the hard part is repack the end checkpoint records when DPT and transaction table
        // has too many entries, we first put all DPT, if has more room then put transaction table
        // if not enough room, we make a new end checkpoint record until we contained all DPT and
        // transaction table

        // 1. first put DPT to chkptDPT
        for (Map.Entry<Long, Long> entry : dirtyPageTable.entrySet()) {
            // 2. if after add this entry, can not fit in one record
            chkptDPT.put(entry.getKey(), entry.getValue());
            if (!EndCheckpointLogRecord.fitsInOneRecord(chkptDPT.size(), chkptTxnTable.size())) {
                // we remove this DPT entry, build a new end checkPoint record and append this full load end checkpoint record
                chkptDPT.remove(entry.getKey());
                LogRecord fullEndRecord = new EndCheckpointLogRecord(chkptDPT, chkptTxnTable);
                logManager.appendToLog(fullEndRecord);

                // after append old full record, we clear chkptDPT and chkptTxnTable, put this DPT entry to cleaned chkptDPT
                chkptDPT.clear();
                chkptTxnTable.clear();

                chkptDPT.put(entry.getKey(), entry.getValue());
            }
            // 3. if after add this DPT log entry can fit, we continue loop
        }
        // 4. the step for add transaction table is same as the step for DPT
        for (Map.Entry<Long, TransactionTableEntry> entry : transactionTable.entrySet()) {
            Long key = entry.getKey();

            TransactionTableEntry transactionTableEntry = entry.getValue();

            Transaction.Status status = transactionTableEntry.transaction.getStatus();
            Long lastLSN = transactionTableEntry.lastLSN;
            Pair<Transaction.Status, Long> val = new Pair<>(status, lastLSN);

            chkptTxnTable.put(key, val);
            if (!EndCheckpointLogRecord.fitsInOneRecord(chkptDPT.size(), chkptTxnTable.size())) {
                chkptTxnTable.remove(key);
                LogRecord fullEndRecord = new EndCheckpointLogRecord(chkptDPT, chkptTxnTable);
                logManager.appendToLog(fullEndRecord);

                chkptDPT.clear();
                chkptTxnTable.clear();

                chkptTxnTable.put(key, val);
            }
        }

        // Last end checkpoint record
        LogRecord endRecord = new EndCheckpointLogRecord(chkptDPT, chkptTxnTable);
        logManager.appendToLog(endRecord);
        // Ensure checkpoint is fully flushed before updating the master record
        flushToLSN(endRecord.getLSN());

        // Update master record
        MasterLogRecord masterRecord = new MasterLogRecord(beginLSN);
        logManager.rewriteMasterRecord(masterRecord);
    }

    /**
     * Flushes the log to at least the specified record,
     * essentially flushing up to and including the page
     * that contains the record specified by the LSN.
     *
     * @param LSN LSN up to which the log should be flushed
     */
    @Override
    public void flushToLSN(long LSN) {
        this.logManager.flushToLSN(LSN);
    }

    /**
     * 当某个页（pageNum）变脏（被修改）时，调用这个方法把它登记到 DPT（Dirty Page Table） 中，
     * 并记录对应的 LSN（这个 LSN 在 DPT 里通常被称为 recLSN）。
     * @param pageNum
     * @param LSN
     */
    @Override
    public void dirtyPage(long pageNum, long LSN) {
        dirtyPageTable.putIfAbsent(pageNum, LSN);
        // Handle race condition where earlier log is beaten to the insertion by
        // a later log.
        dirtyPageTable.computeIfPresent(pageNum, (k, v) -> Math.min(LSN,v));
    }

    @Override
    public void close() {
        this.checkpoint();
        this.logManager.close();
    }

    // Restart Recovery ////////////////////////////////////////////////////////

    /**
     * Called whenever the database starts up, and performs restart recovery.
     * Recovery is complete when the Runnable returned is run to termination.
     * New transactions may be started once this method returns.
     *
     * This should perform the three phases of recovery, and also clean the
     * dirty page table of non-dirty pages (pages that aren't dirty in the
     * buffer manager) between redo and undo, and perform a checkpoint after
     * undo.
     */
    @Override
    public void restart() {
        this.restartAnalysis();
        this.restartRedo();
        this.redoComplete = true;
        this.cleanDPT();
        this.restartUndo();
        this.checkpoint();
    }

    /**
     * This method performs the analysis pass of restart recovery.
     *
     * First, the master record should be read (LSN 0). The master record contains
     * one piece of information: the LSN of the last successful checkpoint.
     *
     * We then begin scanning log records, starting at the beginning of the
     * last successful checkpoint.
     *
     * If the log record is for a transaction operation (getTransNum is present)
     * - update the transaction table
     *
     * If the log record is page-related (getPageNum is present), update the dpt
     *   - update/undoupdate page will dirty pages -> 要加入/更新 DPT
     *   - free/undoalloc page always flush changes to disk -> 说明页变干净了，从 DPT 中移除
     *   - no action needed for alloc/undofree page -> 不需要对 DPT 做操作
     *
     * If the log record is for a change in transaction status:
     * - update transaction status to COMMITTING/RECOVERY_ABORTING/COMPLETE
     * - update the transaction table
     * - if END_TRANSACTION: clean up transaction (Transaction#cleanup), remove
     *   from txn table, and add to endedTransactions
     *
     * If the log record is an end_checkpoint record:
     * - Copy all entries of checkpoint DPT (replace existing entries if any)
     * - Skip txn table entries for transactions that have already ended
     * - Add to transaction table if not already present
     * - Update lastLSN to be the larger of the existing entry's (if any) and
     *   the checkpoint's
     * - The status's in the transaction table should be updated if it is possible
     *   to transition from the status in the table to the status in the
     *   checkpoint. For example, running -> aborting is a possible transition,
     *   but aborting -> running is not.
     *
     * After all records in the log are processed, for each ttable entry:
     *  - if COMMITTING: clean up the transaction, change status to COMPLETE,
     *    remove from the ttable, and append an end record
     *  - if RUNNING: change status to RECOVERY_ABORTING, and append an abort
     *    record
     *  - if RECOVERY_ABORTING: no action needed
     *
     *  estartAnalysis() 的本质就是：
     *  从最近的 Checkpoint 出发
     * →
     *  顺着日志往前看
     * →
     *  一路更新 DPT 和事务表
     * →
     *  遇到 Checkpoint 快照就合并
     * →
     *  扫到头后，把没提交的标记为 Abort（Loser），把快提交的帮它 Commit
     * →
     *  收工！
     */
    void restartAnalysis() {
        // Read master record
        LogRecord record = logManager.fetchLogRecord(0L);
        // Type checking
        assert (record != null && record.getType() == LogType.MASTER);
        MasterLogRecord masterRecord = (MasterLogRecord) record;
        // Get start checkpoint LSN
        long LSN = masterRecord.lastCheckpointLSN;
        // Set of transactions that have completed
        Set<Long> endedTransactions = new HashSet<>();
        // TODO(proj5): implement
        Iterator<LogRecord> iter = logManager.scanFrom(LSN);
        while (iter.hasNext()) {
            LogRecord currRecord = iter.next();

            // ==============================================
            // 1. If the log record is for a transaction operation (getTransNum is present)
            // 事务操作通用逻辑 (有 transNum 的记录)
            // - update the transaction table
            // =====================================================
            if (currRecord.getTransNum().isPresent()) {
                long transNum = currRecord.getTransNum().get();
                // if the transx not in tranx table, build a new transx and add it to tranx table
                if (!transactionTable.containsKey(transNum)) {
                    Transaction transx = newTransaction.apply(transNum);
                    startTransaction(transx);
                }
                // update lastLSN in transx table
                TransactionTableEntry entry = transactionTable.get(transNum);
                entry.lastLSN = currRecord.getLSN();
            }

            // =========================================================================
            // 2. If the log record is page-related (getPageNum is present), update the dpt
            // 页面操作通用逻辑 (有 pageNum 的记录)
            //  - update/undoupdate page will dirty pages -> 要加入/更新 DPT
            //  - free/undoalloc page always flush changes to disk -> 说明页变干净了，从 DPT 中移除
            //  - no action needed for alloc/undofree page -> 不需要对 DPT 做操作
            // =============================================================================
            if (currRecord.getPageNum().isPresent()) {
                long pageNum = currRecord.getPageNum().get();
                long recLSN = currRecord.getLSN();

                if (currRecord instanceof UpdatePageLogRecord
                        || currRecord instanceof UndoUpdatePageLogRecord) {
                    dirtyPage(pageNum, recLSN);
                } else if (currRecord instanceof FreePageLogRecord
                        || currRecord instanceof UndoAllocPageLogRecord) {
                    dirtyPageTable.remove(pageNum);
                }
                // don't do anything for alloc and undofree page
            }

            // =========================================================================
            // 3. If the log record is for a change in transaction status:
            // 事务状态变更逻辑 (Commit / Abort / End)
            // - update transaction status to COMMITTING/RECOVERY_ABORTING/COMPLETE
            // - update the transaction table
            // - if END_TRANSACTION: clean up transaction (Transaction#cleanup), remove
            //   from txn table, and add to endedTransactions
            // =========================================================================
            if (currRecord instanceof CommitTransactionLogRecord) {
                long transNum = currRecord.getTransNum().get();
                // we already update lastLSN in section 1, we only need to update status here
                transactionTable.get(transNum).transaction.setStatus(Transaction.Status.COMMITTING);

            } else if (currRecord instanceof AbortTransactionLogRecord) {
                long transNum = currRecord.getTransNum().get();
                // we already update lastLSN in section 1, we only need to update status here
                transactionTable.get(transNum).transaction.setStatus(Transaction.Status.RECOVERY_ABORTING);

            } else if (currRecord instanceof EndTransactionLogRecord) {
                long transNum = currRecord.getTransNum().get();
                TransactionTableEntry entry = transactionTable.get(transNum);

                //  clean up transaction (Transaction#cleanup), remove
                //  from txn table, and add to endedTransactions
                entry.transaction.cleanup();
                entry.transaction.setStatus(Transaction.Status.COMPLETE);
                transactionTable.remove(transNum);
                endedTransactions.add(transNum);
            }

            // =========================================================================
            // If the log record is an checkPoint record:
            // 检查点记录 (Checkpoint Records)
            // if begin checkPoint, don't do anything
            // if end checkPoint:
            // =========================================================================
            if (currRecord instanceof EndCheckpointLogRecord) {
                Map<Long, Long> dptFromCkprecord = currRecord.getDirtyPageTable();
                Map<Long, Pair<Transaction.Status, Long>> transxTable = currRecord.getTransactionTable();

                // deal with DPT
                for (Map.Entry<Long, Long> entry : dptFromCkprecord.entrySet()) {
                    long pageNum = entry.getKey();
                    long recLSN = entry.getValue();

                    dirtyPageTable.put(pageNum, recLSN);
                }
                // deal with transx table
                for (Map.Entry<Long, Pair<Transaction.Status, Long>> entry : transxTable.entrySet()) {
                    //  - Copy all entries of checkpoint DPT (replace existing entries if any)
                    long transNum = entry.getKey();
                    //  - Skip txn table entries for transactions that have already ended
                    if (endedTransactions.contains(transNum)) {
                        continue;
                    }

                    //  - Add to transaction table if not already present
                    if (!transactionTable.containsKey(transNum)) {
                        Transaction newTransx = newTransaction.apply(transNum);
                        startTransaction(newTransx);
                    }

                    long lastLSN = entry.getValue().getSecond();
                    Transaction.Status status = entry.getValue().getFirst();

                    TransactionTableEntry transactionTableEntry = transactionTable.get(transNum);
                    Transaction transx = transactionTableEntry.transaction;

                    //  - Update lastLSN to be the larger of the existing entry's (if any) and
                    //    the checkpoint's
                    transactionTableEntry.lastLSN = Math.max(transactionTableEntry.lastLSN, lastLSN);

                    //  - The status's in the transaction table should be updated if it is possible
                    //    to transition from the status in the table to the status in the
                    //    checkpoint. For example, running -> aborting is a possible transition,
                    //    but aborting -> running is not.
                    // Transactions will always advance through states in one of two ways:
                    //  - running -> committing -> complete
                    //  - running -> aborting -> complete
                    if (transx.getStatus() == Transaction.Status.RUNNING) {
                        // only update when status are advanced than in transx table
                        if (status == Transaction.Status.ABORTING) {
                            transx.setStatus(Transaction.Status.RECOVERY_ABORTING);
                        } else {
                            transx.setStatus(status);
                        }
                    }
                }
            }
        }
        // After all records in the log are processed, for each ttable entry:
        //  - if COMMITTING: clean up the transaction, change status to COMPLETE,
        //    remove from the ttable, and append an end record
        //  - if RUNNING: change status to RECOVERY_ABORTING, and append an abort
        //    record
        //  - if RECOVERY_ABORTING: no action needed
        List<Long> transNums = new ArrayList<>(transactionTable.keySet());
        for (long transNum : transNums) {
            TransactionTableEntry entry = transactionTable.get(transNum);
            Transaction transx = entry.transaction;

            if (transx.getStatus() == Transaction.Status.COMMITTING) {
                transx.cleanup();
                transx.setStatus(Transaction.Status.COMPLETE);
                transactionTable.remove(transNum);

                // build end log and append it
                long prevLSN = entry.lastLSN;
                LogRecord endRecord = new EndTransactionLogRecord(transNum, prevLSN);
                entry.lastLSN = logManager.appendToLog(endRecord);

            } else if (transx.getStatus() == Transaction.Status.RUNNING) {
                transx.setStatus(Transaction.Status.RECOVERY_ABORTING);

                // build a abort log and append
                long prevLSN = entry.lastLSN;
                LogRecord abortRecord = new AbortTransactionLogRecord(transNum, prevLSN);
                entry.lastLSN = logManager.appendToLog(abortRecord);
            }
        }
    }

    /**
     * This method performs the redo pass of restart recovery. to make buffer
     * manager looked at the same as before when failed happened
     *
     * First, determine the starting point for REDO from the dirty page table.
     *
     * Then, scanning from the starting point, if the record is redoable and
     * - partition-related (Alloc/Free/UndoAlloc/UndoFree..Part), always redo it
     * - allocates a page (AllocPage/UndoFreePage), always redo it
     * - modifies a page (Update/UndoUpdate/Free/UndoAlloc....Page) in
     *   the dirty page table with LSN >= recLSN, the page is fetched from disk,
     *   the pageLSN is checked, and the record is redone if needed.
     */
    void restartRedo() {
        // TODO(proj5): implement
        // ==================================================================
        // 1. determine the starting point for REDO from the dirty page table.
        // the redo phase begins at the lowest recLSN in the dirty page table
        // if not exsit log in DPT, we use beginCheck point LSN
        //==================================================================
        // Read master record
        LogRecord record = logManager.fetchLogRecord(0L);
        // Type checking
        assert (record != null && record.getType() == LogType.MASTER);
        MasterLogRecord masterRecord = (MasterLogRecord) record;
        // Get start checkpoint LSN
        long LSN = masterRecord.lastCheckpointLSN;
        long startRedoLSN = dirtyPageTable.values().stream().min(Long::compare).orElseGet(() -> LSN);

        //========================================================================
        // 2. Then, scanning from the starting point, if the record is redoable and
        // =========================================================================
        Iterator<LogRecord> iter = logManager.scanFrom(LSN);
        while (iter.hasNext()) {
            LogRecord currRecord = iter.next();

            if (currRecord.isUndoable()) {
                // - partition-related (Alloc/Free/UndoAlloc/UndoFree..Part), always redo it
                if (currRecord.getPartNum().isPresent()) {
                    currRecord.redo(this, diskSpaceManager, bufferManager);
                }
                // - allocates a page (AllocPage/UndoFreePage), always redo it
                if (currRecord instanceof AllocPageLogRecord || currRecord instanceof UndoFreePageLogRecord) {
                    currRecord.redo(this, diskSpaceManager, bufferManager);
                }
                // - modifies a page (Update/UndoUpdate/Free/UndoAlloc....Page) in
                //   the dirty page table with LSN >= recLSN, the page is fetched from disk,
                //   the pageLSN is checked, and the record is redone if needed.
                if (currRecord instanceof UpdatePageLogRecord || currRecord instanceof UndoUpdatePageLogRecord
                        || currRecord instanceof UndoAllocPageLogRecord || currRecord instanceof FreePageLogRecord) {
                    long pageNum = currRecord.getPageNum().get();
                    // this page not in DPT, not redo
                    if (!dirtyPageTable.containsKey(pageNum)) {
                        continue;
                    }
                    // this page's LSN less than DPT's recLSN, not redo
                    if (currRecord.getLSN() < dirtyPageTable.get(pageNum)) {
                        continue;
                    }

                    // if the two previous request are satisfied and curr pageLSN bigger than
                    // flushed page LSN
                    Page page = bufferManager.fetchPage(new DummyLockContext(), pageNum);
                    try {
                        if (currRecord.getLSN() > page.getPageLSN()) {
                            currRecord.redo(this, diskSpaceManager, bufferManager);
                        }
                    } finally {
                        page.unpin();
                    }
                }
            }
        }
    }

    /**
     * This method performs the undo pass of restart recovery.

     * First, a priority queue is created sorted on lastLSN of all aborting
     * transactions.
     *
     * Then, always working on the largest LSN in the priority queue until we are done,
     * - if the record is undoable, undo it, and append the appropriate CLR
     * - replace the entry with a new one, using the undoNextLSN if available,
     *   if the prevLSN otherwise.
     * - if the new LSN is 0, clean up the transaction, set the status to complete,
     *   and remove from transaction table.
     */
    void restartUndo() {
        // TODO(proj5): implement
        //========================================================================
        // 1. First, a priority queue is created sorted on lastLSN of all aborting
        // transactions --- has status Recovery-aborting
        //========================================================================

        // store pair (lastLSN, transNum) in priorityQueue
        PriorityQueue<Pair<Long, Long>> pq = new PriorityQueue<>((a, b) -> Long.compare(b.getFirst(), a.getFirst()));
        // store all transaction in transx table that has Recovery-aborting status to pq
        for (Map.Entry<Long, TransactionTableEntry> entry : transactionTable.entrySet()) {
            long transNum = entry.getKey();
            TransactionTableEntry transxEntry = entry.getValue();
            if (transxEntry.transaction.getStatus() == Transaction.Status.RECOVERY_ABORTING) {
                pq.add(new Pair<>(transxEntry.lastLSN, transNum));
            }
        }

        // ===================================================================================
        // 2. Then, always working on the largest LSN in the priority queue until we are done,
        //   - if the record is undoable, undo it, and append the appropriate CLR
        //   - replace the entry with a new one, using the undoNextLSN if available,
        //     if the prevLSN otherwise.
        //   - if the new LSN is 0, clean up the transaction, set the status to complete,
        //     and remove from transaction table.
        // ====================================================================================
        while (!pq.isEmpty()) {
            Pair <Long, Long> top = pq.poll();

            long currLSN = top.getFirst();
            long transNum = top.getSecond();
            TransactionTableEntry transxEntry = transactionTable.get(transNum);

            LogRecord currRecord = logManager.fetchLogRecord(currLSN);
            // if the record is undoable, we write the CLR out and undo it,
            // To actually undo changes, you will need to append the returned CLR and then call redo on it.
            if (currRecord.isUndoable()) {
                long prevLSN = transxEntry.lastLSN;
                LogRecord clr = currRecord.undo(prevLSN);

                // append clr and update lastLSN for this transx
                transxEntry.lastLSN = logManager.appendToLog(clr);

                // actually undo
                clr.redo(this, diskSpaceManager, bufferManager);
            }

            // compute the next Pair<lastLSN, transNum> to add to pq,
            // bc current transNum's pair has been dealed with, so we need to add new one for this trans
            long nextLSN = currRecord.getUndoNextLSN().orElse(currRecord.getPrevLSN().orElse(-1L));

            //  if the new LSN is 0 or -1, this transaction is done, we don't need to add tp pq,
            //  we need clean up the transaction, set the status to complete, end record written
            //  and remove from transaction table.
            if (nextLSN <= 0) {
                transxEntry.transaction.cleanup();
                transxEntry.transaction.setStatus(Transaction.Status.COMPLETE);

                long prevLSN = transxEntry.lastLSN;
                LogRecord endRecord = new EndTransactionLogRecord(transNum, prevLSN);
                transxEntry.lastLSN = logManager.appendToLog(endRecord);

                transactionTable.remove(transNum);

            } else {
                pq.add(new Pair<>(nextLSN, transNum));
            }
        }
    }

    /**
     * Removes pages from the DPT that are not dirty in the buffer manager.
     * This is slow and should only be used during recovery.
     */
    void cleanDPT() {
        Set<Long> dirtyPages = new HashSet<>();
        bufferManager.iterPageNums((pageNum, dirty) -> {
            if (dirty) dirtyPages.add(pageNum);
        });
        Map<Long, Long> oldDPT = new HashMap<>(dirtyPageTable);
        dirtyPageTable.clear();
        for (long pageNum : dirtyPages) {
            if (oldDPT.containsKey(pageNum)) {
                dirtyPageTable.put(pageNum, oldDPT.get(pageNum));
            }
        }
    }

    // Helpers /////////////////////////////////////////////////////////////////
    /**
     * Comparator for Pair<A, B> comparing only on the first element (type A),
     * in reverse order.
     */
    private static class PairFirstReverseComparator<A extends Comparable<A>, B> implements
            Comparator<Pair<A, B>> {
        @Override
        public int compare(Pair<A, B> p0, Pair<A, B> p1) {
            return p1.getFirst().compareTo(p0.getFirst());
        }
    }
}
