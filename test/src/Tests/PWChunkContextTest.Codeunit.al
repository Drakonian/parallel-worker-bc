codeunit 99201 "PW Chunk Context Test"
{
    Subtype = Test;
    TestPermissions = Disabled;

    var
        LibraryAssert: Codeunit "Library Assert";
        TestHelper: Codeunit "PW Test Helper";

    [Test]
    procedure InitSetsIdentifiers()
    // [SCENARIO 1.1] Init from chunk with JSON payload sets BatchId and ChunkIndex
    var
        Ctx: Codeunit "PW Chunk Context";
        Chunk: Record "PW Batch Chunk";
        BatchId: Guid;
        Payload: JsonObject;
    begin
        // [GIVEN] A batch with a chunk
        Payload.Add('Key1', 'Value1');
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Running);
        TestHelper.CreateChunkWithPayload(BatchId, 3, Payload);

        // [WHEN] Init is called
        Chunk.Get(BatchId, 3);
        Ctx.Init(Chunk);

        // [THEN] BatchId and ChunkIndex are set correctly
        LibraryAssert.AreEqual(BatchId, Ctx.GetBatchId(), 'BatchId should match');
        LibraryAssert.AreEqual(3, Ctx.GetChunkIndex(), 'ChunkIndex should match');
    end;

    [Test]
    procedure GetTextInputReturnsCorrectValue()
    // [SCENARIO 1.2] GetTextInput reads a text value from payload
    var
        Ctx: Codeunit "PW Chunk Context";
        Chunk: Record "PW Batch Chunk";
        BatchId: Guid;
        Payload: JsonObject;
    begin
        Payload.Add('Name', 'Hello World');
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Running);
        TestHelper.CreateChunkWithPayload(BatchId, 1, Payload);

        Chunk.Get(BatchId, 1);
        Ctx.Init(Chunk);

        LibraryAssert.AreEqual('Hello World', Ctx.GetTextInput('Name'), 'Text value should match');
    end;

    [Test]
    procedure GetIntInputReturnsCorrectValue()
    // [SCENARIO 1.3] GetIntInput reads an integer value from payload
    var
        Ctx: Codeunit "PW Chunk Context";
        Chunk: Record "PW Batch Chunk";
        BatchId: Guid;
        Payload: JsonObject;
    begin
        Payload.Add('Count', 42);
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Running);
        TestHelper.CreateChunkWithPayload(BatchId, 1, Payload);

        Chunk.Get(BatchId, 1);
        Ctx.Init(Chunk);

        LibraryAssert.AreEqual(42, Ctx.GetIntInput('Count'), 'Integer value should match');
    end;

    [Test]
    procedure GetDecimalInputReturnsCorrectValue()
    // [SCENARIO 1.4] GetDecimalInput reads a decimal value from payload
    var
        Ctx: Codeunit "PW Chunk Context";
        Chunk: Record "PW Batch Chunk";
        BatchId: Guid;
        Payload: JsonObject;
    begin
        Payload.Add('Amount', 123.45);
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Running);
        TestHelper.CreateChunkWithPayload(BatchId, 1, Payload);

        Chunk.Get(BatchId, 1);
        Ctx.Init(Chunk);

        LibraryAssert.AreNearlyEqual(123.45, Ctx.GetDecimalInput('Amount'), 0.001, 'Decimal value should match');
    end;

    [Test]
    procedure GetBoolInputReturnsCorrectValue()
    // [SCENARIO 1.5] GetBoolInput reads a boolean value from payload
    var
        Ctx: Codeunit "PW Chunk Context";
        Chunk: Record "PW Batch Chunk";
        BatchId: Guid;
        Payload: JsonObject;
    begin
        Payload.Add('IsActive', true);
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Running);
        TestHelper.CreateChunkWithPayload(BatchId, 1, Payload);

        Chunk.Get(BatchId, 1);
        Ctx.Init(Chunk);

        LibraryAssert.IsTrue(Ctx.GetBoolInput('IsActive'), 'Boolean value should be true');
    end;

    [Test]
    procedure GetInputArrayReturnsCorrectArray()
    // [SCENARIO 1.6] GetInputArray reads a JSON array from payload
    var
        Ctx: Codeunit "PW Chunk Context";
        Chunk: Record "PW Batch Chunk";
        BatchId: Guid;
        Payload: JsonObject;
        Items: JsonArray;
        ResultArr: JsonArray;
    begin
        Items.Add('A');
        Items.Add('B');
        Items.Add('C');
        Payload.Add('$Items', Items);
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Running);
        TestHelper.CreateChunkWithPayload(BatchId, 1, Payload);

        Chunk.Get(BatchId, 1);
        Ctx.Init(Chunk);
        ResultArr := Ctx.GetItems();

        LibraryAssert.AreEqual(3, ResultArr.Count(), 'Array should have 3 items');
    end;

    [Test]
    procedure GetInputReturnsFullPayload()
    // [SCENARIO 1.7] GetInput returns full JSON object with all keys
    var
        Ctx: Codeunit "PW Chunk Context";
        Chunk: Record "PW Batch Chunk";
        BatchId: Guid;
        Payload: JsonObject;
        Input: JsonObject;
    begin
        Payload.Add('Key1', 'Value1');
        Payload.Add('Key2', 42);
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Running);
        TestHelper.CreateChunkWithPayload(BatchId, 1, Payload);

        Chunk.Get(BatchId, 1);
        Ctx.Init(Chunk);
        Input := Ctx.GetInput();

        LibraryAssert.IsTrue(Input.Contains('Key1'), 'Key1 should exist');
        LibraryAssert.IsTrue(Input.Contains('Key2'), 'Key2 should exist');
    end;

    [Test]
    procedure GetTextInputErrorsOnMissingKey()
    // [SCENARIO 1.8] GetTextInput with missing key raises error
    var
        Ctx: Codeunit "PW Chunk Context";
        Chunk: Record "PW Batch Chunk";
        BatchId: Guid;
        Payload: JsonObject;
    begin
        Payload.Add('OtherKey', 'Value');
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Running);
        TestHelper.CreateChunkWithPayload(BatchId, 1, Payload);
        Chunk.Get(BatchId, 1);
        Ctx.Init(Chunk);

        asserterror Ctx.GetTextInput('MissingKey');

        LibraryAssert.ExpectedError('Key "MissingKey" not found in chunk input.');
    end;

    [Test]
    procedure GetIntInputErrorsOnMissingKey()
    // [SCENARIO 1.9] GetIntInput with missing key raises error
    var
        Ctx: Codeunit "PW Chunk Context";
        Chunk: Record "PW Batch Chunk";
        BatchId: Guid;
        Payload: JsonObject;
    begin
        Payload.Add('OtherKey', 'Value');
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Running);
        TestHelper.CreateChunkWithPayload(BatchId, 1, Payload);
        Chunk.Get(BatchId, 1);
        Ctx.Init(Chunk);

        asserterror Ctx.GetIntInput('MissingKey');

        LibraryAssert.ExpectedError('Key "MissingKey" not found in chunk input.');
    end;

    [Test]
    procedure GetterErrorsBeforeInit()
    // [SCENARIO 1.10] Any getter called before Init raises error
    var
        Ctx: Codeunit "PW Chunk Context";
    begin
        asserterror Ctx.GetBatchId();

        LibraryAssert.ExpectedError('Chunk context has not been initialized.');
    end;

    [Test]
    procedure IsRecordChunkReturnsTrueForRecordPayload()
    // [SCENARIO 1.11] IsRecordChunk returns true when $IsRecordChunk is in payload
    var
        Ctx: Codeunit "PW Chunk Context";
        Chunk: Record "PW Batch Chunk";
        BatchId: Guid;
        Payload: JsonObject;
    begin
        Payload.Add('$IsRecordChunk', true);
        Payload.Add('$TableNo', 18);
        Payload.Add('$FilterView', '');
        Payload.Add('$StartIndex', 1);
        Payload.Add('$EndIndex', 10);
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Running);
        TestHelper.CreateChunkWithPayload(BatchId, 1, Payload);

        Chunk.Get(BatchId, 1);
        Ctx.Init(Chunk);

        LibraryAssert.IsTrue(Ctx.IsRecordChunk(), 'Should be identified as record chunk');
    end;

    [Test]
    procedure IsRecordChunkReturnsFalseForListPayload()
    // [SCENARIO 1.12] IsRecordChunk returns false for list-based payload
    var
        Ctx: Codeunit "PW Chunk Context";
        Chunk: Record "PW Batch Chunk";
        BatchId: Guid;
        Payload: JsonObject;
        Items: JsonArray;
    begin
        Items.Add('Item1');
        Payload.Add('$Items', Items);
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Running);
        TestHelper.CreateChunkWithPayload(BatchId, 1, Payload);

        Chunk.Get(BatchId, 1);
        Ctx.Init(Chunk);

        LibraryAssert.IsFalse(Ctx.IsRecordChunk(), 'Should not be identified as record chunk');
    end;

    [Test]
    procedure GetChunkSizeComputesCorrectly()
    // [SCENARIO 1.13] GetChunkSize computes EndIndex - StartIndex + 1
    var
        Ctx: Codeunit "PW Chunk Context";
        Chunk: Record "PW Batch Chunk";
        BatchId: Guid;
        Payload: JsonObject;
    begin
        Payload.Add('$IsRecordChunk', true);
        Payload.Add('$TableNo', 18);
        Payload.Add('$FilterView', '');
        Payload.Add('$StartIndex', 5);
        Payload.Add('$EndIndex', 15);
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Running);
        TestHelper.CreateChunkWithPayload(BatchId, 1, Payload);

        Chunk.Get(BatchId, 1);
        Ctx.Init(Chunk);

        LibraryAssert.AreEqual(11, Ctx.GetChunkSize(), 'Chunk size should be EndIndex - StartIndex + 1');
    end;

    [Test]
    procedure GetRecordRefErrorsOnNonRecordChunk()
    // [SCENARIO 1.14] GetRecordRef on non-record chunk raises error
    var
        Ctx: Codeunit "PW Chunk Context";
        Chunk: Record "PW Batch Chunk";
        RecRef: RecordRef;
        BatchId: Guid;
        Payload: JsonObject;
    begin
        Payload.Add('Key1', 'Value1');
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Running);
        TestHelper.CreateChunkWithPayload(BatchId, 1, Payload);
        Chunk.Get(BatchId, 1);
        Ctx.Init(Chunk);

        asserterror Ctx.GetRecordRef(RecRef);

        LibraryAssert.ExpectedError('This chunk was not created via RunForRecords.');
    end;

    [Test]
    procedure GetDecimalInputErrorsOnMissingKey()
    // [SCENARIO 1.20] GetDecimalInput with missing key raises error
    var
        Ctx: Codeunit "PW Chunk Context";
        Chunk: Record "PW Batch Chunk";
        BatchId: Guid;
        Payload: JsonObject;
    begin
        Payload.Add('OtherKey', 'Value');
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Running);
        TestHelper.CreateChunkWithPayload(BatchId, 1, Payload);
        Chunk.Get(BatchId, 1);
        Ctx.Init(Chunk);

        asserterror Ctx.GetDecimalInput('MissingKey');

        LibraryAssert.ExpectedError('Key "MissingKey" not found in chunk input.');
    end;

    [Test]
    procedure GetBoolInputErrorsOnMissingKey()
    // [SCENARIO 1.21] GetBoolInput with missing key raises error
    var
        Ctx: Codeunit "PW Chunk Context";
        Chunk: Record "PW Batch Chunk";
        BatchId: Guid;
        Payload: JsonObject;
    begin
        Payload.Add('OtherKey', 'Value');
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Running);
        TestHelper.CreateChunkWithPayload(BatchId, 1, Payload);
        Chunk.Get(BatchId, 1);
        Ctx.Init(Chunk);

        asserterror Ctx.GetBoolInput('MissingKey');

        LibraryAssert.ExpectedError('Key "MissingKey" not found in chunk input.');
    end;

    [Test]
    procedure GetInputArrayErrorsOnMissingKey()
    // [SCENARIO 1.22] GetInputArray with missing key raises error
    var
        Ctx: Codeunit "PW Chunk Context";
        Chunk: Record "PW Batch Chunk";
        BatchId: Guid;
        Payload: JsonObject;
    begin
        Payload.Add('OtherKey', 'Value');
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Running);
        TestHelper.CreateChunkWithPayload(BatchId, 1, Payload);
        Chunk.Get(BatchId, 1);
        Ctx.Init(Chunk);

        asserterror Ctx.GetInputArray('MissingKey');

        LibraryAssert.ExpectedError('Key "MissingKey" not found in chunk input.');
    end;

    [Test]
    procedure SetResultStoresSingleResult()
    // [SCENARIO 1.15] SetResult stores single result readable after SaveResultsTo
    var
        Ctx: Codeunit "PW Chunk Context";
        Chunk: Record "PW Batch Chunk";
        BatchId: Guid;
        Payload: JsonObject;
        Result: JsonObject;
        ResultArray: JsonArray;
        InStream: InStream;
    begin
        Payload.Add('Key1', 'Value1');
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Running);
        TestHelper.CreateChunkWithPayload(BatchId, 1, Payload);
        Chunk.Get(BatchId, 1);
        Ctx.Init(Chunk);

        Result.Add('Count', 5);
        Ctx.SetResult(Result);
        Ctx.SaveResultsTo(Chunk);
        Chunk.Modify();

        Chunk.CalcFields("Result Payload");
        Chunk."Result Payload".CreateInStream(InStream, TextEncoding::UTF8);
        ResultArray.ReadFrom(InStream);
        LibraryAssert.AreEqual(1, ResultArray.Count(), 'Should have 1 result');
    end;

    [Test]
    procedure SetResultReplacesPreviousResult()
    // [SCENARIO 1.16] Calling SetResult twice keeps only the last result
    var
        Ctx: Codeunit "PW Chunk Context";
        Chunk: Record "PW Batch Chunk";
        BatchId: Guid;
        Payload: JsonObject;
        Result1: JsonObject;
        Result2: JsonObject;
        ResultArray: JsonArray;
        ResultObj: JsonObject;
        Token: JsonToken;
        VersionToken: JsonToken;
        InStream: InStream;
    begin
        Payload.Add('Key1', 'Value1');
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Running);
        TestHelper.CreateChunkWithPayload(BatchId, 1, Payload);
        Chunk.Get(BatchId, 1);
        Ctx.Init(Chunk);

        Result1.Add('Version', 1);
        Ctx.SetResult(Result1);
        Result2.Add('Version', 2);
        Ctx.SetResult(Result2);
        Ctx.SaveResultsTo(Chunk);
        Chunk.Modify();

        Chunk.CalcFields("Result Payload");
        Chunk."Result Payload".CreateInStream(InStream, TextEncoding::UTF8);
        ResultArray.ReadFrom(InStream);
        LibraryAssert.AreEqual(1, ResultArray.Count(), 'Should have 1 result');
        ResultArray.Get(0, Token);
        ResultObj := Token.AsObject();
        ResultObj.Get('Version', VersionToken);
        LibraryAssert.AreEqual(2, VersionToken.AsValue().AsInteger(), 'Should be the second result');
    end;

    [Test]
    procedure AppendResultAccumulatesResults()
    // [SCENARIO 1.17] AppendResult called 3 times — array contains 3 objects
    var
        Ctx: Codeunit "PW Chunk Context";
        Chunk: Record "PW Batch Chunk";
        BatchId: Guid;
        Payload: JsonObject;
        Result: JsonObject;
        ResultArray: JsonArray;
        InStream: InStream;
        i: Integer;
    begin
        Payload.Add('Key1', 'Value1');
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Running);
        TestHelper.CreateChunkWithPayload(BatchId, 1, Payload);
        Chunk.Get(BatchId, 1);
        Ctx.Init(Chunk);

        for i := 1 to 3 do begin
            Clear(Result);
            Result.Add('Index', i);
            Ctx.AppendResult(Result);
        end;
        Ctx.SaveResultsTo(Chunk);
        Chunk.Modify();

        Chunk.CalcFields("Result Payload");
        Chunk."Result Payload".CreateInStream(InStream, TextEncoding::UTF8);
        ResultArray.ReadFrom(InStream);
        LibraryAssert.AreEqual(3, ResultArray.Count(), 'Should have 3 results');
    end;

    [Test]
    procedure SetResultThenAppendResultGivesTwoResults()
    // [SCENARIO 1.18] SetResult then AppendResult — array contains 2 objects
    var
        Ctx: Codeunit "PW Chunk Context";
        Chunk: Record "PW Batch Chunk";
        BatchId: Guid;
        Payload: JsonObject;
        Result1: JsonObject;
        Result2: JsonObject;
        ResultArray: JsonArray;
        InStream: InStream;
    begin
        Payload.Add('Key1', 'Value1');
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Running);
        TestHelper.CreateChunkWithPayload(BatchId, 1, Payload);
        Chunk.Get(BatchId, 1);
        Ctx.Init(Chunk);

        Result1.Add('First', true);
        Ctx.SetResult(Result1);
        Result2.Add('Second', true);
        Ctx.AppendResult(Result2);
        Ctx.SaveResultsTo(Chunk);
        Chunk.Modify();

        Chunk.CalcFields("Result Payload");
        Chunk."Result Payload".CreateInStream(InStream, TextEncoding::UTF8);
        ResultArray.ReadFrom(InStream);
        LibraryAssert.AreEqual(2, ResultArray.Count(), 'Should have 2 results');
    end;

    [Test]
    procedure SaveResultsToWithNoResultsLeavesEmptyBlob()
    // [SCENARIO 1.19] SaveResultsTo with no results — blob stays empty
    var
        Ctx: Codeunit "PW Chunk Context";
        Chunk: Record "PW Batch Chunk";
        BatchId: Guid;
        Payload: JsonObject;
    begin
        Payload.Add('Key1', 'Value1');
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Running);
        TestHelper.CreateChunkWithPayload(BatchId, 1, Payload);
        Chunk.Get(BatchId, 1);
        Ctx.Init(Chunk);

        Ctx.SaveResultsTo(Chunk);
        Chunk.Modify();

        Chunk.CalcFields("Result Payload");
        LibraryAssert.IsFalse(Chunk."Result Payload".HasValue(), 'Result blob should be empty');
    end;

    [Test]
    procedure SetResultErrorsBeforeInit()
    // [SCENARIO 1.23] SetResult called before Init raises error
    var
        Ctx: Codeunit "PW Chunk Context";
        Result: JsonObject;
    begin
        asserterror Ctx.SetResult(Result);

        LibraryAssert.ExpectedError('Chunk context has not been initialized.');
    end;

    [Test]
    procedure AppendResultErrorsBeforeInit()
    // [SCENARIO 1.24] AppendResult called before Init raises error
    var
        Ctx: Codeunit "PW Chunk Context";
        Result: JsonObject;
    begin
        asserterror Ctx.AppendResult(Result);

        LibraryAssert.ExpectedError('Chunk context has not been initialized.');
    end;

    [Test]
    procedure GetRecordRefErrorsWhenRecordSetIsEmpty()
    // [SCENARIO 1.25] GetRecordRef fails loudly when the chunk's filtered set is now empty
    var
        Ctx: Codeunit "PW Chunk Context";
        SourceBatch: Record "PW Batch";
        TargetRef: RecordRef;
    begin
        TestHelper.CreateSourceBatches('PW_CTX_RANGE', 6, SourceBatch);
        InitRecordContext(Ctx, SourceBatch, 1, 5);

        SourceBatch.DeleteAll();

        asserterror Ctx.GetRecordRef(TargetRef);

        LibraryAssert.ExpectedError('no longer matches the data');
    end;

    [Test]
    procedure GetRecordRefErrorsWhenRecordInRangeIsDeleted()
    // [SCENARIO 1.26] GetRecordRef fails loudly when a record inside the chunk's range is gone
    var
        Ctx: Codeunit "PW Chunk Context";
        SourceBatch: Record "PW Batch";
        TargetRef: RecordRef;
    begin
        TestHelper.CreateSourceBatches('PW_CTX_RANGE', 6, SourceBatch);
        InitRecordContext(Ctx, SourceBatch, 3, 5);

        SourceBatch.FindSet();
        SourceBatch.Next(3);
        SourceBatch.Delete();

        asserterror Ctx.GetRecordRef(TargetRef);

        LibraryAssert.ExpectedError('no longer matches the data');
    end;

    [Test]
    procedure GetRecordRefErrorsWhenRecordInRangeLeftFilter()
    // [SCENARIO 1.27] GetRecordRef fails loudly when the chunk's first record no longer matches the filter
    var
        Ctx: Codeunit "PW Chunk Context";
        SourceBatch: Record "PW Batch";
        TargetRef: RecordRef;
    begin
        TestHelper.CreateSourceBatches('PW_CTX_RANGE', 6, SourceBatch);
        InitRecordContext(Ctx, SourceBatch, 3, 5);

        SourceBatch.FindSet();
        SourceBatch.Next(2);
        SourceBatch."Company Name" := 'PW_CTX_MOVED';
        SourceBatch.Modify();

        asserterror Ctx.GetRecordRef(TargetRef);

        LibraryAssert.ExpectedError('no longer matches the data');
    end;

    [Test]
    procedure GetRecordRefIgnoresChangesBeforeRange()
    // [SCENARIO 1.28] A record leaving the set before this chunk's range does not shift the range
    var
        Ctx: Codeunit "PW Chunk Context";
        SourceBatch: Record "PW Batch";
        TargetRef: RecordRef;
        ExpectedId: Guid;
    begin
        TestHelper.CreateSourceBatches('PW_CTX_RANGE', 6, SourceBatch);
        InitRecordContext(Ctx, SourceBatch, 3, 5);

        SourceBatch.FindSet();
        SourceBatch.Next(2);
        ExpectedId := SourceBatch.Id;
        SourceBatch.FindFirst();
        SourceBatch.Delete();

        Ctx.GetRecordRef(TargetRef);

        TargetRef.SetTable(SourceBatch);
        LibraryAssert.AreEqual(ExpectedId, SourceBatch.Id, 'Chunk should still start at its original first record');
    end;

    [Test]
    procedure GetRecordRefKeepsDescendingOrder()
    // [SCENARIO 1.29] GetRecordRef follows a non-primary, descending sort order
    var
        Ctx: Codeunit "PW Chunk Context";
        SourceBatch: Record "PW Batch";
        TargetRef: RecordRef;
        ExpectedId: Guid;
        i: Integer;
    begin
        TestHelper.CreateSourceBatches('PW_CTX_RANGE', 6, SourceBatch);
        // Creation times run against the primary key order, with one tie.
        SourceBatch.FindSet();
        repeat
            SourceBatch."Created At" := CreateDateTime(20260101D, 0T) - (i div 2) * 60000;
            SourceBatch.Modify();
            i += 1;
        until SourceBatch.Next() = 0;

        SourceBatch.SetCurrentKey("Created At");
        SourceBatch.Ascending(false);
        InitRecordContext(Ctx, SourceBatch, 2, 4);
        SourceBatch.FindSet();
        SourceBatch.Next(1);
        ExpectedId := SourceBatch.Id;

        Ctx.GetRecordRef(TargetRef);

        TargetRef.SetTable(SourceBatch);
        LibraryAssert.AreEqual(ExpectedId, SourceBatch.Id, 'Chunk should start at the second record of the sorted set');
    end;

    [Test]
    procedure NextRecordStopsAtChunkEnd()
    // [SCENARIO 1.30] NextRecord visits exactly the chunk's records, even if the worker moves them out of the filter
    var
        Ctx: Codeunit "PW Chunk Context";
        SourceBatch: Record "PW Batch";
        ProcessedBatch: Record "PW Batch";
        TargetRef: RecordRef;
        Visited: Integer;
    begin
        TestHelper.CreateSourceBatches('PW_CTX_MOVED', 0, ProcessedBatch);
        TestHelper.CreateSourceBatches('PW_CTX_RANGE', 6, SourceBatch);
        InitRecordContext(Ctx, SourceBatch, 2, 4);

        Ctx.GetRecordRef(TargetRef);
        repeat
            Visited += 1;
            ProcessedBatch.Get(TargetRef.RecordId());
            ProcessedBatch."Company Name" := 'PW_CTX_MOVED';
            ProcessedBatch.Modify();
        until not Ctx.NextRecord(TargetRef);

        LibraryAssert.AreEqual(3, Visited, 'Every record of the chunk should be visited once');
        LibraryAssert.AreEqual(3, SourceBatch.Count(), 'Records of other chunks should not be touched');
    end;

    [Test]
    procedure NextRecordErrorsWhenRecordLeavesDuringProcessing()
    // [SCENARIO 1.31] NextRecord fails instead of continuing into the next chunk's records
    var
        Ctx: Codeunit "PW Chunk Context";
        SourceBatch: Record "PW Batch";
        TargetRef: RecordRef;
    begin
        TestHelper.CreateSourceBatches('PW_CTX_RANGE', 6, SourceBatch);
        InitRecordContext(Ctx, SourceBatch, 1, 3);
        Ctx.GetRecordRef(TargetRef);

        SourceBatch.FindSet();
        SourceBatch.Next(1);
        SourceBatch.Delete();

        LibraryAssert.IsTrue(Ctx.NextRecord(TargetRef), 'The third record is still in the range');
        asserterror Ctx.NextRecord(TargetRef);

        LibraryAssert.ExpectedError('no longer matches the data');
    end;

    [Test]
    procedure NextRecordRequiresGetRecordRef()
    // [SCENARIO 1.32] NextRecord errors if GetRecordRef was not called first
    var
        Ctx: Codeunit "PW Chunk Context";
        SourceBatch: Record "PW Batch";
        TargetRef: RecordRef;
    begin
        TestHelper.CreateSourceBatches('PW_CTX_RANGE', 2, SourceBatch);
        InitRecordContext(Ctx, SourceBatch, 1, 2);

        asserterror Ctx.NextRecord(TargetRef);

        LibraryAssert.ExpectedError('Call GetRecordRef before NextRecord');
    end;

    [Test]
    procedure GetRecordRefAppliesOtherFilterGroup()
    // [SCENARIO 1.33] A filter from another filter group limits the chunk together with the group 0 filter
    var
        Ctx: Codeunit "PW Chunk Context";
        SourceBatch: Record "PW Batch";
        TargetRef: RecordRef;
    begin
        CreateBatchesWithOneFailed(SourceBatch);
        SourceBatch.FilterGroup(2);
        SourceBatch.SetRange(Status, "PW Batch Status"::Pending);
        SourceBatch.FilterGroup(0);
        InitContext(Ctx, BuildFilterGroupPayload(SourceBatch, 0, 2, 1, 5));

        Ctx.GetRecordRef(TargetRef);

        LibraryAssert.AreEqual(5, TargetRef.Count(), 'Filters of both groups should apply');
        LibraryAssert.AreEqual(5, CountVisited(Ctx, TargetRef), 'Only matching records should be visited');
        LibraryAssert.AreEqual(0, TargetRef.FilterGroup(), 'The worker should start in filter group 0');
    end;

    [Test]
    procedure GetRecordRefAppliesActiveFilterGroup()
    // [SCENARIO 1.34] The caller's RecordRef may be in a filter group other than 0
    var
        Ctx: Codeunit "PW Chunk Context";
        SourceBatch: Record "PW Batch";
        TargetRef: RecordRef;
    begin
        CreateBatchesWithOneFailed(SourceBatch);
        SourceBatch.FilterGroup(2);
        SourceBatch.SetRange(Status, "PW Batch Status"::Pending);
        InitContext(Ctx, BuildFilterGroupPayload(SourceBatch, 2, 0, 1, 5));

        Ctx.GetRecordRef(TargetRef);

        LibraryAssert.AreEqual(5, TargetRef.Count(), 'Filters of both groups should apply');
        LibraryAssert.AreEqual(5, CountVisited(Ctx, TargetRef), 'Only matching records should be visited');
    end;

    [Test]
    procedure GetRecordRefAppliesCrossColumnFilter()
    // [SCENARIO 1.35] Filter group -1 keeps its OR logic
    var
        Ctx: Codeunit "PW Chunk Context";
        SourceBatch: Record "PW Batch";
        TargetRef: RecordRef;
    begin
        CreateBatchesWithOneFailed(SourceBatch);
        SourceBatch.FindLast();
        SourceBatch."Timeout Seconds" := 7;
        SourceBatch.Modify();
        SourceBatch.FilterGroup(-1);
        SourceBatch.SetRange(Status, "PW Batch Status"::Failed);
        SourceBatch.SetRange("Timeout Seconds", 7);
        SourceBatch.FilterGroup(0);
        InitContext(Ctx, BuildFilterGroupPayload(SourceBatch, 0, -1, 1, 2));

        Ctx.GetRecordRef(TargetRef);

        LibraryAssert.AreEqual(2, TargetRef.Count(), 'Records matching either filter should be included');
        LibraryAssert.AreEqual(2, CountVisited(Ctx, TargetRef), 'Both matching records should be visited');
    end;

    [Test]
    procedure GetRecordRefErrorsWhenRecordIsInsertedIntoRange()
    // [SCENARIO 1.36] GetRecordRef fails if a record was added inside the chunk's range
    var
        Ctx: Codeunit "PW Chunk Context";
        SourceBatch: Record "PW Batch";
        TargetRef: RecordRef;
    begin
        CreateBatchesByTime(SourceBatch);
        InitRecordContext(Ctx, SourceBatch, 1, 3);
        InsertBatchAtMinute(SourceBatch, 5);

        asserterror Ctx.GetRecordRef(TargetRef);

        LibraryAssert.ExpectedError('no longer matches the data');
    end;

    [Test]
    procedure NextRecordErrorsWhenRecordIsInsertedDuringProcessing()
    // [SCENARIO 1.37] NextRecord fails instead of leaving the chunk's last record unprocessed
    var
        Ctx: Codeunit "PW Chunk Context";
        SourceBatch: Record "PW Batch";
        TargetRef: RecordRef;
    begin
        CreateBatchesByTime(SourceBatch);
        InitRecordContext(Ctx, SourceBatch, 1, 3);
        Ctx.GetRecordRef(TargetRef);
        InsertBatchAtMinute(SourceBatch, 5);

        LibraryAssert.IsTrue(Ctx.NextRecord(TargetRef), 'The second record should be found');
        asserterror Ctx.NextRecord(TargetRef);

        LibraryAssert.ExpectedError('no longer matches the data');
    end;

    [Test]
    procedure NextRecordErrorsWhenLastRecordOfTableDisappears()
    // [SCENARIO 1.38] NextRecord fails if the set ends before the chunk does
    var
        Ctx: Codeunit "PW Chunk Context";
        SourceBatch: Record "PW Batch";
        TargetRef: RecordRef;
    begin
        TestHelper.CreateSourceBatches('PW_CTX_RANGE', 3, SourceBatch);
        InitRecordContext(Ctx, SourceBatch, 2, 3);
        Ctx.GetRecordRef(TargetRef);
        SourceBatch.FindLast();
        SourceBatch.Delete();

        asserterror Ctx.NextRecord(TargetRef);

        LibraryAssert.ExpectedError('no longer matches the data');
    end;

    [Test]
    procedure NextRecordHandlesSingleRecordChunk()
    // [SCENARIO 1.39] A chunk with one record ends at once and does not move to the next chunk's record
    var
        Ctx: Codeunit "PW Chunk Context";
        SourceBatch: Record "PW Batch";
        TargetRef: RecordRef;
    begin
        TestHelper.CreateSourceBatches('PW_CTX_RANGE', 3, SourceBatch);
        InitRecordContext(Ctx, SourceBatch, 2, 2);

        Ctx.GetRecordRef(TargetRef);

        LibraryAssert.AreEqual(1, CountVisited(Ctx, TargetRef), 'Only one record should be visited');
    end;

    [Test]
    procedure NextRecordAllowsWorkerToDeleteRecords()
    // [SCENARIO 1.40] A worker can delete the records it processes
    var
        Ctx: Codeunit "PW Chunk Context";
        SourceBatch: Record "PW Batch";
        TargetRef: RecordRef;
        Visited: Integer;
    begin
        TestHelper.CreateSourceBatches('PW_CTX_RANGE', 6, SourceBatch);
        InitRecordContext(Ctx, SourceBatch, 2, 4);

        Ctx.GetRecordRef(TargetRef);
        repeat
            Visited += 1;
            TargetRef.Delete();
        until not Ctx.NextRecord(TargetRef);

        LibraryAssert.AreEqual(3, Visited, 'Every record of the chunk should be visited once');
        LibraryAssert.AreEqual(3, SourceBatch.Count(), 'Records of other chunks should not be deleted');
    end;

    [Test]
    procedure GetRecordRefRestartsChunk()
    // [SCENARIO 1.41] Calling GetRecordRef again lets the worker loop over the chunk a second time
    var
        Ctx: Codeunit "PW Chunk Context";
        SourceBatch: Record "PW Batch";
        FirstRef: RecordRef;
        SecondRef: RecordRef;
    begin
        TestHelper.CreateSourceBatches('PW_CTX_RANGE', 6, SourceBatch);
        InitRecordContext(Ctx, SourceBatch, 2, 4);

        Ctx.GetRecordRef(FirstRef);
        LibraryAssert.AreEqual(3, CountVisited(Ctx, FirstRef), 'First pass should visit the whole chunk');
        Ctx.GetRecordRef(SecondRef);
        LibraryAssert.AreEqual(3, CountVisited(Ctx, SecondRef), 'Second pass should visit the whole chunk');
    end;

    [Test]
    procedure NextRecordErrorsOnNonRecordChunk()
    // [SCENARIO 1.42] NextRecord on a non-record chunk raises error
    var
        Ctx: Codeunit "PW Chunk Context";
        TargetRef: RecordRef;
        EmptyPayload: JsonObject;
    begin
        InitContext(Ctx, EmptyPayload);

        asserterror Ctx.NextRecord(TargetRef);

        LibraryAssert.ExpectedError('This chunk was not created via RunForRecords');
    end;

    [Test]
    procedure GetRecordRefHandlesSpecialCharactersInKey()
    // [SCENARIO 1.43] Key values containing the position format's own delimiters are restored correctly
    var
        PaymentTerms: Record "Payment Terms";
        Ctx: Codeunit "PW Chunk Context";
        SourceRef: RecordRef;
        TargetRef: RecordRef;
        ExpectedCode: Text;
        KeyCode: Text;
        i: Integer;
    begin
        PaymentTerms.SetFilter(Code, 'PWX*');
        PaymentTerms.DeleteAll();
        foreach KeyCode in 'PWX)B|PWX(B|PWX,B=1|PWX''B|PWX"B|PWX B'.Split('|') do begin
            PaymentTerms.Init();
            PaymentTerms.Code := CopyStr(KeyCode, 1, MaxStrLen(PaymentTerms.Code));
            PaymentTerms.Insert();
        end;

        for i := 1 to 6 do begin
            Clear(Ctx);
            Clear(TargetRef);
            SourceRef.GetTable(PaymentTerms);
            InitContext(Ctx, TestHelper.BuildRecordRefPayload(SourceRef, i, i));
            ExpectedCode := SourceRef.Field(PaymentTerms.FieldNo(Code)).Value();

            Ctx.GetRecordRef(TargetRef);

            LibraryAssert.AreEqual(ExpectedCode, Format(TargetRef.Field(PaymentTerms.FieldNo(Code)).Value()), 'Chunk should start at its own record');
        end;

        PaymentTerms.DeleteAll();
    end;

    [Test]
    procedure GetRecordRefHandlesCompositeKey()
    // [SCENARIO 1.44] Tables with several primary key fields are supported
    var
        SourceChunk: Record "PW Batch Chunk";
        Ctx: Codeunit "PW Chunk Context";
        SourceRef: RecordRef;
        TargetRef: RecordRef;
        SourceId: Guid;
        i: Integer;
    begin
        SourceId := TestHelper.CreateBatch("PW Batch Status"::Completed);
        for i := 1 to 5 do
            TestHelper.CreateSimpleChunk(SourceId, i, "PW Chunk Status"::Completed);
        SourceChunk.SetRange("Batch Id", SourceId);
        SourceRef.GetTable(SourceChunk);
        InitContext(Ctx, TestHelper.BuildRecordRefPayload(SourceRef, 2, 4));

        Ctx.GetRecordRef(TargetRef);

        TargetRef.SetTable(SourceChunk);
        LibraryAssert.AreEqual(2, SourceChunk."Chunk Index", 'Chunk should start at the second record');
        LibraryAssert.AreEqual(3, CountVisited(Ctx, TargetRef), 'Chunk should visit 3 records');
    end;

    local procedure CreateBatchesWithOneFailed(var SourceBatch: Record "PW Batch")
    begin
        TestHelper.CreateSourceBatches('PW_CTX_RANGE', 6, SourceBatch);
        SourceBatch.FindSet();
        SourceBatch.Next(2);
        SourceBatch.Status := "PW Batch Status"::Failed;
        SourceBatch.Modify();
    end;

    local procedure CreateBatchesByTime(var SourceBatch: Record "PW Batch")
    var
        Minute: Integer;
    begin
        TestHelper.CreateSourceBatches('PW_CTX_RANGE', 0, SourceBatch);
        for Minute := 0 to 3 do
            InsertBatchAtMinute(SourceBatch, Minute * 10);
        SourceBatch.SetCurrentKey("Created At");
    end;

    local procedure InsertBatchAtMinute(var SourceBatch: Record "PW Batch"; Minute: Integer)
    var
        NewBatch: Record "PW Batch";
    begin
        NewBatch.Id := CreateGuid();
        NewBatch."Company Name" := CopyStr(SourceBatch.GetFilter("Company Name"), 1, MaxStrLen(NewBatch."Company Name"));
        NewBatch."Created At" := CreateDateTime(20260101D, 120000T) + Minute * 60000;
        NewBatch.Insert();
    end;

    local procedure BuildFilterGroupPayload(var SourceBatch: Record "PW Batch"; ActiveGroup: Integer; OtherGroup: Integer; StartIndex: Integer; EndIndex: Integer) Payload: JsonObject
    var
        SourceRef: RecordRef;
        GroupView: JsonObject;
        FilterGroupViews: JsonArray;
    begin
        Payload := TestHelper.BuildRecordPayload(SourceBatch, StartIndex, EndIndex);
        SourceRef.GetTable(SourceBatch);
        SourceRef.FilterGroup(OtherGroup);
        GroupView.Add('Group', OtherGroup);
        GroupView.Add('View', SourceRef.GetView(false));
        FilterGroupViews.Add(GroupView);
        SourceRef.FilterGroup(ActiveGroup);
        Payload.Replace('$FilterGroup', ActiveGroup);
        Payload.Replace('$FilterView', SourceRef.GetView(false));
        Payload.Replace('$FilterGroupViews', FilterGroupViews);
    end;

    local procedure CountVisited(var Ctx: Codeunit "PW Chunk Context"; var TargetRef: RecordRef) Visited: Integer
    begin
        repeat
            Visited += 1;
        until not Ctx.NextRecord(TargetRef);
    end;

    local procedure InitRecordContext(var Ctx: Codeunit "PW Chunk Context"; var SourceBatch: Record "PW Batch"; StartIndex: Integer; EndIndex: Integer)
    begin
        InitContext(Ctx, TestHelper.BuildRecordPayload(SourceBatch, StartIndex, EndIndex));
    end;

    local procedure InitContext(var Ctx: Codeunit "PW Chunk Context"; Payload: JsonObject)
    var
        Chunk: Record "PW Batch Chunk";
        BatchId: Guid;
    begin
        BatchId := TestHelper.CreateBatch("PW Batch Status"::Running);
        TestHelper.CreateChunkWithPayload(BatchId, 1, Payload);
        Chunk.Get(BatchId, 1);
        Ctx.Init(Chunk);
    end;
}
