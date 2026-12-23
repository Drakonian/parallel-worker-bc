/// <summary>
/// Runs the dispatcher inside the test session. No background session is involved,
/// so these tests work with the default test isolation.
/// </summary>
codeunit 99210 "PW Task Dispatcher Test"
{
    Subtype = Test;
    TestPermissions = Disabled;

    var
        LibraryAssert: Codeunit "Library Assert";
        TestHelper: Codeunit "PW Test Helper";
        MarkerTok: Label 'PW_DISPATCH_MARKER', Locked = true;

    [Test]
    procedure SuccessfulWorkerCompletesChunkAndBatch()
    // [SCENARIO 16.1] Worker changes, results and Completed status are all saved, and the batch finishes
    var
        Batch: Record "PW Batch";
        Chunk: Record "PW Batch Chunk";
        Coordinator: Codeunit "PW Batch Coordinator";
        Results: List of [JsonObject];
        BatchId: Guid;
    begin
        DeleteMarkers();
        BatchId := TestHelper.CreateWorkerBatch("PW Worker Type"::TestWriteWorker, 1);
        TestHelper.CreateChunkWithPayload(BatchId, 1, TestHelper.BuildWritePayload(MarkerTok, 0, false));

        RunDispatcher(BatchId, 1);

        Chunk.Get(BatchId, 1);
        LibraryAssert.IsTrue(Chunk.Status = "PW Chunk Status"::Completed, 'Chunk should be Completed');
        LibraryAssert.AreNotEqual(0DT, Chunk."Completed At", 'Completed At should be set');
        LibraryAssert.AreEqual(SessionId(), Chunk."Session Id", 'Session Id should be stored');
        LibraryAssert.AreEqual(ServiceInstanceId(), Chunk."Server Instance Id", 'Server Instance Id should be stored');
        LibraryAssert.AreEqual(1, TestHelper.CountMarkers(MarkerTok), 'Worker changes should be saved');
        Coordinator.GetResults(BatchId, Results);
        LibraryAssert.AreEqual(1, Results.Count(), 'Result should be saved');

        Batch.Get(BatchId);
        LibraryAssert.IsTrue(Batch.Status = "PW Batch Status"::Completed, 'Batch should be Completed');
        LibraryAssert.AreEqual(1, Batch."Completed Chunks", 'Completed counter should be updated');
        LibraryAssert.AreNotEqual(0DT, Batch."Completed At", 'Batch Completed At should be set');
    end;

    [Test]
    procedure FailedWorkerRollsBackAndStoresError()
    // [SCENARIO 16.2] Worker changes are rolled back, and the chunk is Failed with the worker's error
    var
        Chunk: Record "PW Batch Chunk";
        Coordinator: Codeunit "PW Batch Coordinator";
        Errors: List of [Text];
        BatchId: Guid;
    begin
        DeleteMarkers();
        BatchId := TestHelper.CreateWorkerBatch("PW Worker Type"::TestWriteWorker, 1);
        TestHelper.CreateChunkWithPayload(BatchId, 1, TestHelper.BuildWritePayload(MarkerTok, 0, true));

        RunDispatcher(BatchId, 1);

        Chunk.Get(BatchId, 1);
        LibraryAssert.IsTrue(Chunk.Status = "PW Chunk Status"::Failed, 'Chunk should be Failed');
        LibraryAssert.AreNotEqual(0DT, Chunk."Completed At", 'Completed At should be set');
        LibraryAssert.AreEqual(0, TestHelper.CountMarkers(MarkerTok), 'Worker changes should be rolled back');
        Coordinator.GetErrors(BatchId, Errors);
        LibraryAssert.AreEqual(1, Errors.Count(), 'Should have 1 error');
        LibraryAssert.AreEqual('Test error after write', Errors.Get(1), 'Worker error should be stored');
        LibraryAssert.IsTrue(Coordinator.GetStatus(BatchId) = "PW Batch Status"::Failed, 'Batch should be Failed');
    end;

    [Test]
    procedure WorkerCommitFailsChunk()
    // [SCENARIO 16.3] A worker that calls Commit() fails its chunk
    var
        Chunk: Record "PW Batch Chunk";
        EmptyPayload: JsonObject;
        BatchId: Guid;
    begin
        BatchId := TestHelper.CreateWorkerBatch("PW Worker Type"::TestCommitWorker, 1);
        TestHelper.CreateChunkWithPayload(BatchId, 1, EmptyPayload);

        RunDispatcher(BatchId, 1);

        Chunk.Get(BatchId, 1);
        LibraryAssert.IsTrue(Chunk.Status = "PW Chunk Status"::Failed, 'Chunk should be Failed');
        LibraryAssert.AreNotEqual('', Chunk."Error Message", 'Commit error should be stored');
    end;

    [Test]
    procedure RecoveredChunkIsNotStartedAgain()
    // [SCENARIO 16.4] A queued session does not run a chunk that recovery has already failed
    var
        Chunk: Record "PW Batch Chunk";
        BatchId: Guid;
    begin
        DeleteMarkers();
        BatchId := TestHelper.CreateWorkerBatch("PW Worker Type"::TestWriteWorker, 1);
        TestHelper.CreateChunkWithPayload(BatchId, 1, TestHelper.BuildWritePayload(MarkerTok, 0, false));
        Chunk.Get(BatchId, 1);
        Chunk.Status := "PW Chunk Status"::Failed;
        Chunk."Error Message" := 'Recovered';
        Chunk.Modify();

        RunDispatcher(BatchId, 1);

        Chunk.Get(BatchId, 1);
        LibraryAssert.IsTrue(Chunk.Status = "PW Chunk Status"::Failed, 'Chunk should stay Failed');
        LibraryAssert.AreEqual('Recovered', Chunk."Error Message", 'Recovery error should be kept');
        LibraryAssert.AreEqual(0, TestHelper.CountMarkers(MarkerTok), 'Worker should not run');
    end;

    [Test]
    procedure DeletedChunkIsIgnored()
    // [SCENARIO 16.5] A queued session ends quietly if Cleanup deleted its chunk
    var
        Chunk: Record "PW Batch Chunk";
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchId: Guid;
    begin
        DeleteMarkers();
        BatchId := TestHelper.CreateWorkerBatch("PW Worker Type"::TestWriteWorker, 1);
        TestHelper.CreateChunkWithPayload(BatchId, 1, TestHelper.BuildWritePayload(MarkerTok, 0, false));
        Chunk.Get(BatchId, 1);
        Coordinator.Cleanup(BatchId);
        Commit(); // The dispatcher starts from a clean transaction

        Codeunit.Run(DispatcherId(), Chunk);

        LibraryAssert.AreEqual(0, TestHelper.CountMarkers(MarkerTok), 'Worker should not run');
    end;

    [Test]
    procedure BatchFinishesOnlyWithLastChunk()
    // [SCENARIO 16.6] The batch stays Running until every chunk is done, then becomes PartialFailure
    var
        Batch: Record "PW Batch";
        BatchId: Guid;
    begin
        DeleteMarkers();
        BatchId := TestHelper.CreateWorkerBatch("PW Worker Type"::TestWriteWorker, 2);
        TestHelper.CreateChunkWithPayload(BatchId, 1, TestHelper.BuildWritePayload(MarkerTok, 0, false));
        TestHelper.CreateChunkWithPayload(BatchId, 2, TestHelper.BuildWritePayload(MarkerTok, 0, true));

        RunDispatcher(BatchId, 1);

        Batch.Get(BatchId);
        LibraryAssert.IsTrue(Batch.Status = "PW Batch Status"::Running, 'Batch should still be Running');
        LibraryAssert.AreEqual(1, Batch."Completed Chunks", 'First chunk should be counted');

        RunDispatcher(BatchId, 2);

        Batch.Get(BatchId);
        LibraryAssert.IsTrue(Batch.Status = "PW Batch Status"::PartialFailure, 'Batch should be PartialFailure');
        LibraryAssert.AreEqual(1, Batch."Completed Chunks", 'One chunk should be completed');
        LibraryAssert.AreEqual(1, Batch."Failed Chunks", 'One chunk should be failed');
        LibraryAssert.AreEqual(1, TestHelper.CountMarkers(MarkerTok), 'Only the successful chunk should save changes');
    end;

    [Test]
    procedure RecordChunkProcessesItsRange()
    // [SCENARIO 16.7] A record chunk runs through the dispatcher and processes exactly its own records
    var
        SourceBatch: Record "PW Batch";
        Coordinator: Codeunit "PW Batch Coordinator";
        Results: List of [JsonObject];
        BatchId: Guid;
    begin
        TestHelper.CreateSourceBatches('PW_DISPATCH_RANGE', 6, SourceBatch);
        BatchId := TestHelper.CreateWorkerBatch("PW Worker Type"::TestRecordWorker, 1);
        TestHelper.CreateChunkWithPayload(BatchId, 1, TestHelper.BuildRecordPayload(SourceBatch, 2, 4));

        RunDispatcher(BatchId, 1);

        Coordinator.GetResults(BatchId, Results);
        LibraryAssert.AreEqual(1, Results.Count(), 'Chunk should complete');
        LibraryAssert.AreEqual(3, Results.Get(1).GetInteger('RecordCount'), 'Chunk should process 3 records');
    end;

    [Test]
    procedure ChangedRangeFailsChunk()
    // [SCENARIO 16.8] A record chunk whose range changed before it started is Failed, not Completed
    var
        SourceBatch: Record "PW Batch";
        Coordinator: Codeunit "PW Batch Coordinator";
        Errors: List of [Text];
        BatchId: Guid;
    begin
        TestHelper.CreateSourceBatches('PW_DISPATCH_RANGE', 6, SourceBatch);
        BatchId := TestHelper.CreateWorkerBatch("PW Worker Type"::TestRecordWorker, 1);
        TestHelper.CreateChunkWithPayload(BatchId, 1, TestHelper.BuildRecordPayload(SourceBatch, 2, 4));
        SourceBatch.FindSet();
        SourceBatch.Next(2);
        SourceBatch.Delete();

        RunDispatcher(BatchId, 1);

        LibraryAssert.IsTrue(Coordinator.GetStatus(BatchId) = "PW Batch Status"::Failed, 'Batch should be Failed');
        Coordinator.GetErrors(BatchId, Errors);
        LibraryAssert.AreEqual(1, Errors.Count(), 'Should have 1 error');
        LibraryAssert.IsTrue(Errors.Get(1).Contains('no longer matches the data'), 'Error should explain the changed range');
    end;

    local procedure DeleteMarkers()
    var
        MarkerBatch: Record "PW Batch";
    begin
        // The default test runner rolls back per codeunit, so earlier tests leave their markers behind.
        MarkerBatch.SetRange("Company Name", MarkerTok);
        MarkerBatch.DeleteAll();
    end;

    local procedure RunDispatcher(BatchId: Guid; ChunkIndex: Integer)
    var
        Chunk: Record "PW Batch Chunk";
    begin
        Chunk.Get(BatchId, ChunkIndex);
        Commit(); // The dispatcher starts from a clean transaction
        Codeunit.Run(DispatcherId(), Chunk);
    end;

    local procedure DispatcherId(): Integer
    begin
        // PW Task Dispatcher is internal to the app, so it can only be run by its id.
        exit(99002);
    end;
}
