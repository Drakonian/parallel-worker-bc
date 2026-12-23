codeunit 99202 "PW Coordinator Test"
{
    Subtype = Test;
    TestPermissions = Disabled;

    var
        LibraryAssert: Codeunit "Library Assert";
        TestHelper: Codeunit "PW Test Helper";

    #region Status & Query Methods

    [Test]
    procedure GetStatusReturnsRunning()
    // [SCENARIO 2.1] GetStatus on Running batch returns Running
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
    begin
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Running);

        LibraryAssert.IsTrue(
            Coordinator.GetStatus(BatchId) = "PW Batch Status"::Running,
            'Status should be Running');
    end;

    [Test]
    procedure GetStatusReturnsCompleted()
    // [SCENARIO 2.2] GetStatus on Completed batch
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
    begin
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Completed);

        LibraryAssert.IsTrue(
            Coordinator.GetStatus(BatchId) = "PW Batch Status"::Completed,
            'Status should be Completed');
    end;

    [Test]
    procedure GetStatusReturnsFailed()
    // [SCENARIO 2.3] GetStatus on Failed batch
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
    begin
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Failed);

        LibraryAssert.IsTrue(
            Coordinator.GetStatus(BatchId) = "PW Batch Status"::Failed,
            'Status should be Failed');
    end;

    [Test]
    procedure GetStatusReturnsPartialFailure()
    // [SCENARIO 2.4] GetStatus on PartialFailure batch
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
    begin
        BatchId := TestHelper.CreateBatch("PW Batch Status"::PartialFailure);

        LibraryAssert.IsTrue(
            Coordinator.GetStatus(BatchId) = "PW Batch Status"::PartialFailure,
            'Status should be PartialFailure');
    end;

    [Test]
    procedure GetStatusReturnsFailedForNonExistentBatch()
    // [SCENARIO 2.5] GetStatus with non-existent BatchId returns Failed
    var
        Coordinator: Codeunit "PW Batch Coordinator";
    begin
        LibraryAssert.IsTrue(
            Coordinator.GetStatus(CreateGuid()) = "PW Batch Status"::Failed,
            'Non-existent batch should return Failed');
    end;

    [Test]
    procedure GetCompletedChunksReturnsCorrectCount()
    // [SCENARIO 2.6] GetCompletedChunks returns the stored count
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
    begin
        BatchId := TestHelper.CreateBatchEx("PW Batch Status"::Running, 5, 3, 0);

        LibraryAssert.AreEqual(3, Coordinator.GetCompletedChunks(BatchId), 'Completed chunks should be 3');
    end;

    [Test]
    procedure GetTotalChunksReturnsCorrectCount()
    // [SCENARIO 2.7] GetTotalChunks returns the stored count
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
    begin
        BatchId := TestHelper.CreateBatchEx("PW Batch Status"::Running, 5, 0, 0);

        LibraryAssert.AreEqual(5, Coordinator.GetTotalChunks(BatchId), 'Total chunks should be 5');
    end;

    [Test]
    procedure IsFinishedTrueForCompleted()
    // [SCENARIO 2.8] IsFinished returns true for Completed
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
    begin
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Completed);

        LibraryAssert.IsTrue(Coordinator.IsFinished(BatchId), 'Completed batch should be finished');
    end;

    [Test]
    procedure IsFinishedTrueForFailed()
    // [SCENARIO 2.9] IsFinished returns true for Failed
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
    begin
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Failed);

        LibraryAssert.IsTrue(Coordinator.IsFinished(BatchId), 'Failed batch should be finished');
    end;

    [Test]
    procedure IsFinishedTrueForPartialFailure()
    // [SCENARIO 2.10] IsFinished returns true for PartialFailure
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
    begin
        BatchId := TestHelper.CreateBatch("PW Batch Status"::PartialFailure);

        LibraryAssert.IsTrue(Coordinator.IsFinished(BatchId), 'PartialFailure batch should be finished');
    end;

    [Test]
    procedure IsFinishedFalseForRunning()
    // [SCENARIO 2.11] IsFinished returns false for Running
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
    begin
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Running);

        LibraryAssert.IsFalse(Coordinator.IsFinished(BatchId), 'Running batch should not be finished');
    end;

    [Test]
    procedure IsFinishedFalseForPending()
    // [SCENARIO 2.12] IsFinished returns false for Pending
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
    begin
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Pending);

        LibraryAssert.IsFalse(Coordinator.IsFinished(BatchId), 'Pending batch should not be finished');
    end;

    [Test]
    procedure IsFinishedTrueForNonExistentBatch()
    // [SCENARIO 2.13] IsFinished with non-existent BatchId returns true
    var
        Coordinator: Codeunit "PW Batch Coordinator";
    begin
        LibraryAssert.IsTrue(Coordinator.IsFinished(CreateGuid()), 'Non-existent batch should be considered finished');
    end;

    [Test]
    procedure WaitForCompletionReturnsTrueForCompletedBatch()
    // [SCENARIO 2.14] WaitForCompletion on already-Completed batch returns true
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
    begin
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Completed);
        Commit(); // WaitForCompletion requires a clean transaction state

        LibraryAssert.IsTrue(Coordinator.WaitForCompletion(BatchId), 'Should return true for completed batch');
    end;

    [Test]
    procedure WaitForCompletionReturnsFalseForFailedBatch()
    // [SCENARIO 2.15] WaitForCompletion on already-Failed batch returns false
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
    begin
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Failed);
        Commit(); // WaitForCompletion requires a clean transaction state

        LibraryAssert.IsFalse(Coordinator.WaitForCompletion(BatchId), 'Should return false for failed batch');
    end;

    [Test]
    procedure WaitForCompletionReturnsTrueForNullGuid()
    // [SCENARIO 2.16] WaitForCompletion with null GUID returns true
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        NullId: Guid;
    begin
        LibraryAssert.IsTrue(Coordinator.WaitForCompletion(NullId), 'Should return true for null GUID');
    end;

    [Test]
    procedure WaitForCompletionReturnsFalseForNonExistentBatch()
    // [SCENARIO 2.17] WaitForCompletion with non-existent non-null batch returns false
    var
        Coordinator: Codeunit "PW Batch Coordinator";
    begin
        LibraryAssert.IsFalse(Coordinator.WaitForCompletion(CreateGuid()),
            'Should return false for non-existent batch');
    end;

    [Test]
    procedure GetCompletedChunksReturnsZeroForNonExistentBatch()
    // [SCENARIO 2.18] GetCompletedChunks with non-existent batch returns 0
    var
        Coordinator: Codeunit "PW Batch Coordinator";
    begin
        LibraryAssert.AreEqual(0, Coordinator.GetCompletedChunks(CreateGuid()),
            'Non-existent batch should return 0 completed chunks');
    end;

    [Test]
    procedure GetTotalChunksReturnsZeroForNonExistentBatch()
    // [SCENARIO 2.19] GetTotalChunks with non-existent batch returns 0
    var
        Coordinator: Codeunit "PW Batch Coordinator";
    begin
        LibraryAssert.AreEqual(0, Coordinator.GetTotalChunks(CreateGuid()),
            'Non-existent batch should return 0 total chunks');
    end;

    #endregion

    #region Result Collection

    [Test]
    procedure GetResultsSingleChunkSingleResult()
    // [SCENARIO 3.1] GetResults — single completed chunk with 1 result
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
        ResultObj: JsonObject;
        ResultArr: JsonArray;
        Results: List of [JsonObject];
    begin
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Completed);
        ResultObj.Add('Value', 42);
        ResultArr.Add(ResultObj);
        TestHelper.CreateChunkWithResult(BatchId, 1, ResultArr);

        Coordinator.GetResults(BatchId, Results);

        LibraryAssert.AreEqual(1, Results.Count(), 'Should return 1 result');
    end;

    [Test]
    procedure GetResultsMultipleChunks()
    // [SCENARIO 3.2] GetResults — multiple completed chunks aggregated
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
        Result1: JsonObject;
        Result2: JsonObject;
        Arr1: JsonArray;
        Arr2: JsonArray;
        Results: List of [JsonObject];
    begin
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Completed);
        Result1.Add('Chunk', 1);
        Arr1.Add(Result1);
        TestHelper.CreateChunkWithResult(BatchId, 1, Arr1);
        Result2.Add('Chunk', 2);
        Arr2.Add(Result2);
        TestHelper.CreateChunkWithResult(BatchId, 2, Arr2);

        Coordinator.GetResults(BatchId, Results);

        LibraryAssert.AreEqual(2, Results.Count(), 'Should return 2 results');
    end;

    [Test]
    procedure GetResultsFlattenMultipleResultsPerChunk()
    // [SCENARIO 3.3] GetResults — multiple results per chunk are flattened
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
        Obj1: JsonObject;
        Obj2: JsonObject;
        Obj3: JsonObject;
        Arr: JsonArray;
        Results: List of [JsonObject];
    begin
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Completed);
        Obj1.Add('Row', 1);
        Obj2.Add('Row', 2);
        Obj3.Add('Row', 3);
        Arr.Add(Obj1);
        Arr.Add(Obj2);
        Arr.Add(Obj3);
        TestHelper.CreateChunkWithResult(BatchId, 1, Arr);

        Coordinator.GetResults(BatchId, Results);

        LibraryAssert.AreEqual(3, Results.Count(), 'Should return 3 results');
    end;

    [Test]
    procedure GetResultsSkipsFailedChunks()
    // [SCENARIO 3.4] GetResults — only returns completed chunk results
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
        ResultObj: JsonObject;
        ResultArr: JsonArray;
        InputPayload: JsonObject;
        Results: List of [JsonObject];
    begin
        BatchId := TestHelper.CreateBatch("PW Batch Status"::PartialFailure);
        ResultObj.Add('Value', 1);
        ResultArr.Add(ResultObj);
        TestHelper.CreateChunkWithResult(BatchId, 1, ResultArr);
        TestHelper.CreateChunkWithError(BatchId, 2, 'Some error', InputPayload);

        Coordinator.GetResults(BatchId, Results);

        LibraryAssert.AreEqual(1, Results.Count(), 'Should return only 1 result');
    end;

    [Test]
    procedure GetResultsReturnsEmptyForNoCompletedChunks()
    // [SCENARIO 3.5] GetResults — no completed chunks returns empty list
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
        InputPayload: JsonObject;
        Results: List of [JsonObject];
    begin
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Failed);
        TestHelper.CreateChunkWithError(BatchId, 1, 'Error 1', InputPayload);

        Coordinator.GetResults(BatchId, Results);

        LibraryAssert.AreEqual(0, Results.Count(), 'Should return 0 results');
    end;

    [Test]
    procedure GetErrorsSingleFailedChunk()
    // [SCENARIO 3.6] GetErrors — single failed chunk
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
        InputPayload: JsonObject;
        Errors: List of [Text];
    begin
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Failed);
        TestHelper.CreateChunkWithError(BatchId, 1, 'Something went wrong', InputPayload);

        Coordinator.GetErrors(BatchId, Errors);

        LibraryAssert.AreEqual(1, Errors.Count(), 'Should return 1 error');
        LibraryAssert.AreEqual('Something went wrong', Errors.Get(1), 'Error message should match');
    end;

    [Test]
    procedure GetErrorsMultipleFailedChunks()
    // [SCENARIO 3.7] GetErrors — multiple failed chunks
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
        InputPayload: JsonObject;
        Errors: List of [Text];
    begin
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Failed);
        TestHelper.CreateChunkWithError(BatchId, 1, 'Error A', InputPayload);
        TestHelper.CreateChunkWithError(BatchId, 2, 'Error B', InputPayload);

        Coordinator.GetErrors(BatchId, Errors);

        LibraryAssert.AreEqual(2, Errors.Count(), 'Should return 2 errors');
    end;

    [Test]
    procedure GetErrorsSkipsCompletedChunks()
    // [SCENARIO 3.8] GetErrors — only returns failed chunk errors
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
        ResultArr: JsonArray;
        ResultObj: JsonObject;
        InputPayload: JsonObject;
        Errors: List of [Text];
    begin
        BatchId := TestHelper.CreateBatch("PW Batch Status"::PartialFailure);
        ResultObj.Add('Value', 1);
        ResultArr.Add(ResultObj);
        TestHelper.CreateChunkWithResult(BatchId, 1, ResultArr);
        TestHelper.CreateChunkWithError(BatchId, 2, 'Error only', InputPayload);

        Coordinator.GetErrors(BatchId, Errors);

        LibraryAssert.AreEqual(1, Errors.Count(), 'Should return 1 error');
    end;

    [Test]
    procedure GetErrorsReturnsEmptyForNoFailedChunks()
    // [SCENARIO 3.9] GetErrors — no failed chunks returns empty list
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
        ResultArr: JsonArray;
        ResultObj: JsonObject;
        Errors: List of [Text];
    begin
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Completed);
        ResultObj.Add('Value', 1);
        ResultArr.Add(ResultObj);
        TestHelper.CreateChunkWithResult(BatchId, 1, ResultArr);

        Coordinator.GetErrors(BatchId, Errors);

        LibraryAssert.AreEqual(0, Errors.Count(), 'Should return 0 errors');
    end;

    [Test]
    procedure GetFailedChunkInputsReturnsOriginalPayload()
    // [SCENARIO 3.10] GetFailedChunkInputs — returns original input payload
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
        InputPayload: JsonObject;
        FailedInputs: List of [JsonObject];
        Token: JsonToken;
    begin
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Failed);
        InputPayload.Add('DocumentNo', 'INV-001');
        TestHelper.CreateChunkWithError(BatchId, 1, 'Post failed', InputPayload);

        Coordinator.GetFailedChunkInputs(BatchId, FailedInputs);

        LibraryAssert.AreEqual(1, FailedInputs.Count(), 'Should return 1 failed input');
        FailedInputs.Get(1).Get('DocumentNo', Token);
        LibraryAssert.AreEqual('INV-001', Token.AsValue().AsText(), 'Input payload should match');
    end;

    [Test]
    procedure GetFailedChunkInputsSkipsCompletedChunks()
    // [SCENARIO 3.11] GetFailedChunkInputs — skips completed chunks
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
        ResultArr: JsonArray;
        ResultObj: JsonObject;
        InputPayload: JsonObject;
        FailedInputs: List of [JsonObject];
    begin
        BatchId := TestHelper.CreateBatch("PW Batch Status"::PartialFailure);
        ResultObj.Add('Value', 1);
        ResultArr.Add(ResultObj);
        TestHelper.CreateChunkWithResult(BatchId, 1, ResultArr);
        InputPayload.Add('Key', 'FailedData');
        TestHelper.CreateChunkWithError(BatchId, 2, 'Error', InputPayload);

        Coordinator.GetFailedChunkInputs(BatchId, FailedInputs);

        LibraryAssert.AreEqual(1, FailedInputs.Count(), 'Should return 1 failed input');
    end;

    [Test]
    procedure GetErrorsPreservesMultiLineFullError()
    // [SCENARIO 3.13] GetErrors returns the full multi-line error, not just the first line
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
        Errors: List of [Text];
        MultiLineError: Text;
    begin
        MultiLineError := 'First line' + NewLine() + 'Second line' + NewLine() + 'Third line';
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Failed);
        TestHelper.CreateChunkWithFullError(BatchId, 1, MultiLineError);

        Coordinator.GetErrors(BatchId, Errors);

        LibraryAssert.AreEqual(1, Errors.Count(), 'Should return 1 error');
        LibraryAssert.AreEqual(MultiLineError, Errors.Get(1), 'Multi-line error text should be preserved');
    end;

    [Test]
    procedure GetFailedChunkInputsReturnsEmptyForNoFailedChunks()
    // [SCENARIO 3.12] GetFailedChunkInputs — no failed chunks returns empty list
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
        ResultArr: JsonArray;
        ResultObj: JsonObject;
        FailedInputs: List of [JsonObject];
    begin
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Completed);
        ResultObj.Add('Value', 1);
        ResultArr.Add(ResultObj);
        TestHelper.CreateChunkWithResult(BatchId, 1, ResultArr);

        Coordinator.GetFailedChunkInputs(BatchId, FailedInputs);

        LibraryAssert.AreEqual(0, FailedInputs.Count(), 'Should return 0 failed inputs');
    end;

    #endregion

    #region Cleanup

    [Test]
    procedure CleanupDeletesBatchRecord()
    // [SCENARIO 4.1] Cleanup deletes the batch record
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        Batch: Record "PW Batch";
        BatchId: Guid;
    begin
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Completed);

        Coordinator.Cleanup(BatchId);

        LibraryAssert.IsFalse(Batch.Get(BatchId), 'Batch should be deleted');
    end;

    [Test]
    procedure CleanupDeletesAllChunkRecords()
    // [SCENARIO 4.2] Cleanup deletes all chunk records for that batch
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        Chunk: Record "PW Batch Chunk";
        BatchId: Guid;
    begin
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Completed);
        TestHelper.CreateSimpleChunk(BatchId, 1, "PW Chunk Status"::Completed);
        TestHelper.CreateSimpleChunk(BatchId, 2, "PW Chunk Status"::Completed);
        TestHelper.CreateSimpleChunk(BatchId, 3, "PW Chunk Status"::Completed);

        Coordinator.Cleanup(BatchId);

        Chunk.SetRange("Batch Id", BatchId);
        LibraryAssert.AreEqual(0, Chunk.Count(), 'All chunks should be deleted');
    end;

    [Test]
    procedure CleanupDoesNotAffectOtherBatches()
    // [SCENARIO 4.3] Cleanup does not affect other batches
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        Batch: Record "PW Batch";
        Chunk: Record "PW Batch Chunk";
        BatchId1: Guid;
        BatchId2: Guid;
    begin
        BatchId1 := TestHelper.CreateBatch("PW Batch Status"::Completed);
        TestHelper.CreateSimpleChunk(BatchId1, 1, "PW Chunk Status"::Completed);
        BatchId2 := TestHelper.CreateBatch("PW Batch Status"::Completed);
        TestHelper.CreateSimpleChunk(BatchId2, 1, "PW Chunk Status"::Completed);

        Coordinator.Cleanup(BatchId1);

        LibraryAssert.IsTrue(Batch.Get(BatchId2), 'Batch 2 should still exist');
        Chunk.SetRange("Batch Id", BatchId2);
        LibraryAssert.AreEqual(1, Chunk.Count(), 'Batch 2 chunks should still exist');
    end;

    #endregion

    #region Recovery & Liveness

    [Test]
    procedure WaitForCompletionReconcilesStalledCounters()
    // [SCENARIO 14.1] All chunks terminal but batch counters stale (dispatcher died
    // between its chunk commit and the counter update) — WaitForCompletion recounts
    // and reaches a terminal status instead of polling forever
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
    begin
        BatchId := TestHelper.CreateBatchEx("PW Batch Status"::Running, 2, 1, 0);
        TestHelper.CreateSimpleChunk(BatchId, 1, "PW Chunk Status"::Completed);
        TestHelper.CreateSimpleChunk(BatchId, 2, "PW Chunk Status"::Completed);
        Commit(); // WaitForCompletion requires a clean transaction state

        LibraryAssert.IsTrue(
            Coordinator.SetPollInterval(50).SetBatchTimeout(10).WaitForCompletion(BatchId),
            'Stalled batch should be reconciled to Completed');
        LibraryAssert.IsTrue(
            Coordinator.GetStatus(BatchId) = "PW Batch Status"::Completed,
            'Status should be Completed after reconciliation');
        LibraryAssert.AreEqual(2, Coordinator.GetCompletedChunks(BatchId), 'Counters should be recounted');

        Coordinator.Cleanup(BatchId);
        Commit();
    end;

    [Test]
    procedure WaitForCompletionRecoversDeadRunningChunk()
    // [SCENARIO 14.2] Running chunk whose session no longer exists is marked Failed
    // and its error is reported
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        Errors: List of [Text];
        BatchId: Guid;
    begin
        BatchId := TestHelper.CreateBatchEx("PW Batch Status"::Running, 1, 0, 0);
        TestHelper.CreateChunkWithSession(BatchId, 1, "PW Chunk Status"::Running, 99999999);
        Commit(); // WaitForCompletion requires a clean transaction state

        LibraryAssert.IsFalse(
            Coordinator.SetSessionTimeout(1000).SetPollInterval(100).SetBatchTimeout(15).WaitForCompletion(BatchId),
            'Batch with a dead running session should fail');
        LibraryAssert.IsTrue(
            Coordinator.GetStatus(BatchId) = "PW Batch Status"::Failed,
            'Status should be Failed');

        Coordinator.GetErrors(BatchId, Errors);
        LibraryAssert.AreEqual(1, Errors.Count(), 'Should have 1 error from the dead session');

        Coordinator.Cleanup(BatchId);
        Commit();
    end;

    [Test]
    procedure WaitForCompletionRecoversDeadPendingChunk()
    // [SCENARIO 14.3] Pending chunk with a stored session id whose session died
    // before reaching Running is also recovered — not only Running chunks
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        Errors: List of [Text];
        BatchId: Guid;
    begin
        BatchId := TestHelper.CreateBatchEx("PW Batch Status"::Running, 1, 0, 0);
        TestHelper.CreateChunkWithSession(BatchId, 1, "PW Chunk Status"::Pending, 99999999);
        Commit(); // WaitForCompletion requires a clean transaction state

        LibraryAssert.IsFalse(
            Coordinator.SetSessionTimeout(1000).SetPollInterval(100).SetBatchTimeout(15).WaitForCompletion(BatchId),
            'Batch with a dead pending session should fail');
        LibraryAssert.IsTrue(
            Coordinator.GetStatus(BatchId) = "PW Batch Status"::Failed,
            'Status should be Failed');

        Coordinator.GetErrors(BatchId, Errors);
        LibraryAssert.AreEqual(1, Errors.Count(), 'Should have 1 error from the dead session');

        Coordinator.Cleanup(BatchId);
        Commit();
    end;

    [Test]
    procedure WaitForCompletionErrorsInsideWriteTransaction()
    // [SCENARIO 14.4] WaitForCompletion inside a write transaction errors —
    // its recovery paths commit internally
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
    begin
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Running);

        asserterror Coordinator.WaitForCompletion(BatchId);

        LibraryAssert.ExpectedError('Cannot wait for a parallel batch while a write transaction is active');
    end;

    [Test]
    procedure WaitForCompletionRecoversDeadRunningChunkWithoutSessionTimeout()
    // [SCENARIO 14.5] A dead Running session is recovered even if SetSessionTimeout was never called
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
    begin
        BatchId := TestHelper.CreateBatchEx("PW Batch Status"::Running, 1, 0, 0);
        TestHelper.CreateChunkWithSession(BatchId, 1, "PW Chunk Status"::Running, 99999999);
        Commit(); // WaitForCompletion requires a clean transaction state

        LibraryAssert.IsFalse(
            Coordinator.SetPollInterval(100).SetBatchTimeout(15).WaitForCompletion(BatchId),
            'Batch with a dead running session should fail');
        LibraryAssert.IsTrue(
            Coordinator.GetStatus(BatchId) = "PW Batch Status"::Failed,
            'Status should be Failed');

        Coordinator.Cleanup(BatchId);
        Commit();
    end;

    [Test]
    procedure RecoverFailsDeadRunningChunk()
    // [SCENARIO 14.6] Recover repairs a batch with a dead session without waiting
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
    begin
        BatchId := TestHelper.CreateBatchEx("PW Batch Status"::Running, 1, 0, 0);
        TestHelper.CreateChunkWithSession(BatchId, 1, "PW Chunk Status"::Running, 99999999);
        Commit(); // Recover requires a clean transaction state

        Coordinator.Recover(BatchId);

        LibraryAssert.IsTrue(
            Coordinator.GetStatus(BatchId) = "PW Batch Status"::Failed,
            'Status should be Failed');

        Coordinator.Cleanup(BatchId);
        Commit();
    end;

    [Test]
    procedure RecoverReconcilesStalledCounters()
    // [SCENARIO 14.7] Recover recounts a batch whose chunks are all finished
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
    begin
        BatchId := TestHelper.CreateBatchEx("PW Batch Status"::Running, 1, 0, 0);
        TestHelper.CreateSimpleChunk(BatchId, 1, "PW Chunk Status"::Completed);
        Commit(); // Recover requires a clean transaction state

        Coordinator.Recover(BatchId);

        LibraryAssert.IsTrue(
            Coordinator.GetStatus(BatchId) = "PW Batch Status"::Completed,
            'Status should be Completed');

        Coordinator.Cleanup(BatchId);
        Commit();
    end;

    [Test]
    procedure RecoverLeavesQueuedChunkWithoutSessionTimeout()
    // [SCENARIO 14.8] Recover does not fail a queued chunk when no session timeout is known
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
    begin
        BatchId := TestHelper.CreateBatchEx("PW Batch Status"::Running, 1, 0, 0);
        TestHelper.CreateChunkWithSession(BatchId, 1, "PW Chunk Status"::Pending, 99999999);
        Commit(); // Recover requires a clean transaction state

        Coordinator.Recover(BatchId);

        LibraryAssert.IsTrue(
            Coordinator.GetStatus(BatchId) = "PW Batch Status"::Running,
            'Status should still be Running');

        Coordinator.Cleanup(BatchId);
        Commit();
    end;

    [Test]
    procedure RecoverFailsDeadChunksOfAnotherServerInstance()
    // [SCENARIO 14.9] Running and timed-out Pending chunks are recovered after their server instance is gone
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        Batch: Record "PW Batch";
        Chunk: Record "PW Batch Chunk";
        BatchId: Guid;
    begin
        BatchId := TestHelper.CreateBatchEx("PW Batch Status"::Running, 2, 0, 0);
        Batch.Get(BatchId);
        Batch."Session Timeout (ms)" := 1000;
        Batch."Created At" := CurrentDateTime() - 3600000;
        Batch.Modify();
        TestHelper.CreateChunkWithSession(BatchId, 1, "PW Chunk Status"::Pending, 99999999);
        TestHelper.CreateChunkWithSession(BatchId, 2, "PW Chunk Status"::Running, 99999999);
        Chunk.SetRange("Batch Id", BatchId);
        Chunk.ModifyAll("Server Instance Id", ServiceInstanceId() + 100000);
        Commit(); // Recover requires a clean transaction state

        Coordinator.Recover(BatchId);

        LibraryAssert.IsTrue(
            Coordinator.GetStatus(BatchId) = "PW Batch Status"::Failed,
            'Status should be Failed');

        Coordinator.Cleanup(BatchId);
        Commit();
    end;

    [Test]
    procedure RecoverKeepsChunkOfLiveSession()
    // [SCENARIO 14.10] Recover does not fail a Running chunk whose session is alive
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
    begin
        BatchId := TestHelper.CreateBatchEx("PW Batch Status"::Running, 1, 0, 0);
        TestHelper.CreateChunkWithSession(BatchId, 1, "PW Chunk Status"::Running, SessionId());
        Commit(); // Recover requires a clean transaction state

        Coordinator.Recover(BatchId);

        LibraryAssert.IsTrue(
            Coordinator.GetStatus(BatchId) = "PW Batch Status"::Running,
            'Status should still be Running');

        Coordinator.Cleanup(BatchId);
        Commit();
    end;

    [Test]
    procedure WaitForCompletionKeepsChunkOfLiveSession()
    // [SCENARIO 14.11] The dead-session check, now active by default, leaves a slow but live worker alone
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
    begin
        BatchId := TestHelper.CreateBatchEx("PW Batch Status"::Running, 1, 0, 0);
        TestHelper.CreateChunkWithSession(BatchId, 1, "PW Chunk Status"::Running, SessionId());
        Commit(); // WaitForCompletion requires a clean transaction state

        // The check first runs after 2 seconds, so wait longer than that.
        LibraryAssert.IsFalse(
            Coordinator.SetPollInterval(100).SetBatchTimeout(4).WaitForCompletion(BatchId),
            'Waiting should time out');
        LibraryAssert.IsTrue(
            Coordinator.GetStatus(BatchId) = "PW Batch Status"::Running,
            'Status should still be Running');

        Coordinator.Cleanup(BatchId);
        Commit();
    end;

    [Test]
    procedure RecoverKeepsCompletedChunks()
    // [SCENARIO 14.12] Recover fails only the dead chunk, so the batch becomes PartialFailure
    var
        Batch: Record "PW Batch";
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
    begin
        BatchId := TestHelper.CreateBatchEx("PW Batch Status"::Running, 2, 0, 0);
        TestHelper.CreateChunkWithSession(BatchId, 1, "PW Chunk Status"::Completed, 99999999);
        TestHelper.CreateChunkWithSession(BatchId, 2, "PW Chunk Status"::Running, 99999999);
        Commit(); // Recover requires a clean transaction state

        Coordinator.Recover(BatchId);

        Batch.Get(BatchId);
        LibraryAssert.IsTrue(Batch.Status = "PW Batch Status"::PartialFailure, 'Status should be PartialFailure');
        LibraryAssert.AreEqual(1, Batch."Completed Chunks", 'Completed chunk should be kept');
        LibraryAssert.AreEqual(1, Batch."Failed Chunks", 'Dead chunk should be failed');

        Coordinator.Cleanup(BatchId);
        Commit();
    end;

    [Test]
    procedure RecoverIgnoresFinishedAndMissingBatches()
    // [SCENARIO 14.13] Recover does nothing for a finished batch, an unknown id or a null GUID
    var
        Chunk: Record "PW Batch Chunk";
        Coordinator: Codeunit "PW Batch Coordinator";
        NullId: Guid;
        BatchId: Guid;
    begin
        BatchId := TestHelper.CreateBatchEx("PW Batch Status"::Completed, 1, 1, 0);
        TestHelper.CreateChunkWithSession(BatchId, 1, "PW Chunk Status"::Running, 99999999);
        Commit(); // Recover requires a clean transaction state

        Coordinator.Recover(BatchId);
        Coordinator.Recover(CreateGuid());
        Coordinator.Recover(NullId);

        Chunk.Get(BatchId, 1);
        LibraryAssert.IsTrue(Chunk.Status = "PW Chunk Status"::Running, 'Chunk of a finished batch should not change');

        Coordinator.Cleanup(BatchId);
        Commit();
    end;

    [Test]
    procedure RecoverErrorsInsideWriteTransaction()
    // [SCENARIO 14.14] Recover refuses to run on top of the caller's pending changes
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
    begin
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Running);

        asserterror Coordinator.Recover(BatchId);

        LibraryAssert.ExpectedError('while a write transaction is active');
    end;

    [Test]
    procedure RecoverUsesStoredTimeoutForPendingChunk()
    // [SCENARIO 14.15] A Pending chunk fails only after the session timeout stored on the batch has passed
    var
        Batch: Record "PW Batch";
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
    begin
        BatchId := TestHelper.CreateBatchEx("PW Batch Status"::Running, 1, 0, 0);
        Batch.Get(BatchId);
        Batch."Session Timeout (ms)" := 600000;
        Batch.Modify();
        TestHelper.CreateChunkWithSession(BatchId, 1, "PW Chunk Status"::Pending, 99999999);
        Commit(); // Recover requires a clean transaction state

        Coordinator.Recover(BatchId);
        LibraryAssert.IsTrue(
            Coordinator.GetStatus(BatchId) = "PW Batch Status"::Running,
            'Chunk may still be queued before the timeout');

        Batch.Get(BatchId);
        Batch."Created At" := CurrentDateTime() - 3600000;
        Batch.Modify();
        Commit(); // Recover requires a clean transaction state

        Coordinator.Recover(BatchId);
        LibraryAssert.IsTrue(
            Coordinator.GetStatus(BatchId) = "PW Batch Status"::Failed,
            'Chunk should be failed after the timeout');

        Coordinator.Cleanup(BatchId);
        Commit();
    end;

    #endregion

    #region Configuration Validation

    [Test]
    procedure RunForRecordsRejectsTemporaryRecords()
    // [SCENARIO 15.5] RunForRecords rejects a temporary RecordRef
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        TempBatch: Record "PW Batch" temporary;
        RecRef: RecordRef;
    begin
        TempBatch.Id := CreateGuid();
        TempBatch.Insert();
        RecRef.GetTable(TempBatch);

        asserterror Coordinator.RunForRecords("PW Worker Type"::TestRecordWorker, RecRef);

        LibraryAssert.ExpectedError('does not support temporary records');
    end;

    [Test]
    procedure RunForRecordsRejectsMarkedOnly()
    // [SCENARIO 15.6] RunForRecords rejects a RecordRef filtered by marks
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        RecRef: RecordRef;
    begin
        RecRef.Open(Database::"PW Batch");
        RecRef.MarkedOnly(true);

        asserterror Coordinator.RunForRecords("PW Worker Type"::TestRecordWorker, RecRef);

        LibraryAssert.ExpectedError('does not support MarkedOnly');
    end;

    [Test]
    procedure RunForRecordsRejectsMarkedRecordVariable()
    // [SCENARIO 15.8] Marks set on a Record, as SetSelectionFilter does, are still detected after GetTable
    var
        SourceBatch: Record "PW Batch";
        Coordinator: Codeunit "PW Batch Coordinator";
        RecRef: RecordRef;
    begin
        TestHelper.CreateSourceBatches('PW_TEST_MARKED', 3, SourceBatch);
        SourceBatch.FindFirst();
        SourceBatch.Mark(true);
        SourceBatch.MarkedOnly(true);
        RecRef.GetTable(SourceBatch);
        Commit(); // RunForRecords requires a clean transaction state

        asserterror Coordinator.RunForRecords("PW Worker Type"::TestRecordWorker, RecRef);

        LibraryAssert.ExpectedError('does not support MarkedOnly');
        SourceBatch.MarkedOnly(false);
        SourceBatch.DeleteAll();
        Commit();
    end;

    [Test]
    procedure RunForRecordsRejectsOtherCompany()
    // [SCENARIO 15.7] RunForRecords rejects a RecordRef of another company
    var
        Company: Record Company;
        Coordinator: Codeunit "PW Batch Coordinator";
        RecRef: RecordRef;
    begin
        Company.SetFilter(Name, '<>%1', CompanyName());
        Company.FindFirst();
        RecRef.Open(Database::"PW Batch", false, Company.Name);

        asserterror Coordinator.RunForRecords("PW Worker Type"::TestRecordWorker, RecRef);

        LibraryAssert.ExpectedError('can only process records of the current company');
    end;

    [Test]
    procedure SetThreadsRejectsZero()
    // [SCENARIO 15.1] SetThreads with zero errors instead of silently falling back
    var
        Coordinator: Codeunit "PW Batch Coordinator";
    begin
        asserterror Coordinator.SetThreads(0);

        LibraryAssert.ExpectedError('Thread count must be at least 1');
    end;

    [Test]
    procedure SetThreadsRejectsNegativeCount()
    // [SCENARIO 15.2] SetThreads with a negative count errors
    var
        Coordinator: Codeunit "PW Batch Coordinator";
    begin
        asserterror Coordinator.SetThreads(-3);

        LibraryAssert.ExpectedError('Thread count must be at least 1');
    end;

    [Test]
    procedure RunForListRejectsReservedPayloadKey()
    // [SCENARIO 15.3] RunForList rejects a payload containing a $-prefixed key
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        Items: List of [Text];
        Payload: JsonObject;
    begin
        Items.Add('X');
        Payload.Add('$Items', 'clash');

        asserterror Coordinator.RunForList("PW Worker Type"::TestWorker, Items, Payload);

        LibraryAssert.ExpectedError('reserved');
    end;

    [Test]
    procedure RunForRecordsRejectsReservedPayloadKey()
    // [SCENARIO 15.4] RunForRecords rejects a payload containing a $-prefixed key
    var
        Coordinator: Codeunit "PW Batch Coordinator";
        Batch: Record "PW Batch";
        RecRef: RecordRef;
        Payload: JsonObject;
    begin
        RecRef.GetTable(Batch);
        Payload.Add('$TableNo', 99);

        asserterror Coordinator.RunForRecords("PW Worker Type"::TestRecordWorker, RecRef, Payload);

        LibraryAssert.ExpectedError('reserved');
    end;

    #endregion

    local procedure NewLine(): Text
    var
        LineFeed: Char;
    begin
        LineFeed := 10;
        exit(Format(LineFeed));
    end;
}
