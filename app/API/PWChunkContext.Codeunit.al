/// <summary>
/// Provides access to the input data and result storage for a single chunk during parallel execution.
/// </summary>
codeunit 99001 "PW Chunk Context"
{
    Access = Public;

    var
        InputJson: JsonObject;
        Results: JsonArray;
        BatchId: Guid;
        ChunkIndex: Integer;
        RecordsVisited: Integer;
        IsInitialized: Boolean;
        KeyNotFoundErr: Label 'Key "%1" not found in chunk input.', Comment = '%1 = JSON key name';
        NotRecordChunkErr: Label 'This chunk was not created via RunForRecords.';
        NoCurrentRecordErr: Label 'Call GetRecordRef before NextRecord.';
        NotInitializedErr: Label 'Chunk context has not been initialized.';
        RecordSetChangedErr: Label 'The chunk''s record range no longer matches the data: records in the range were added, removed or moved since the batch was created.';

    procedure Init(var Chunk: Record "PW Batch Chunk")
    var
        InStream: InStream;
    begin
        BatchId := Chunk."Batch Id";
        ChunkIndex := Chunk."Chunk Index";
        Clear(InputJson);
        Clear(Results);
        RecordsVisited := 0;

        Chunk.CalcFields("Input Payload");
        if Chunk."Input Payload".HasValue() then begin
            Chunk."Input Payload".CreateInStream(InStream, TextEncoding::UTF8);
            InputJson.ReadFrom(InStream);
        end;

        IsInitialized := true;
    end;

    procedure SaveResultsTo(var Chunk: Record "PW Batch Chunk")
    var
        OutStream: OutStream;
    begin
        if Results.Count() = 0 then
            exit;

        Chunk."Result Payload".CreateOutStream(OutStream, TextEncoding::UTF8);
        Results.WriteTo(OutStream);
    end;

    /// <summary>
    /// Returns the unique identifier of the batch this chunk belongs to.
    /// </summary>
    /// <returns>The batch GUID.</returns>
    procedure GetBatchId(): Guid
    begin
        CheckInitialized();
        exit(BatchId);
    end;

    /// <summary>
    /// Returns the 1-based index of this chunk within the batch.
    /// </summary>
    /// <returns>The chunk index.</returns>
    procedure GetChunkIndex(): Integer
    begin
        CheckInitialized();
        exit(ChunkIndex);
    end;

    /// <summary>
    /// Returns the full input payload for this chunk as a JSON object.
    /// </summary>
    /// <returns>The chunk's input JSON object.</returns>
    procedure GetInput(): JsonObject
    begin
        CheckInitialized();
        exit(InputJson);
    end;

    /// <summary>
    /// Reads a text value from the chunk input by key.
    /// </summary>
    /// <param name="InputKey">The JSON key to look up.</param>
    /// <returns>The text value associated with the key.</returns>
    procedure GetTextInput(InputKey: Text): Text
    var
        Token: JsonToken;
    begin
        CheckInitialized();
        if not InputJson.Get(InputKey, Token) then
            Error(KeyNotFoundErr, InputKey);
        exit(Token.AsValue().AsText());
    end;

    /// <summary>
    /// Reads an integer value from the chunk input by key.
    /// </summary>
    /// <param name="InputKey">The JSON key to look up.</param>
    /// <returns>The integer value associated with the key.</returns>
    procedure GetIntInput(InputKey: Text): Integer
    var
        Token: JsonToken;
    begin
        CheckInitialized();
        if not InputJson.Get(InputKey, Token) then
            Error(KeyNotFoundErr, InputKey);
        exit(Token.AsValue().AsInteger());
    end;

    /// <summary>
    /// Reads a decimal value from the chunk input by key.
    /// </summary>
    /// <param name="InputKey">The JSON key to look up.</param>
    /// <returns>The decimal value associated with the key.</returns>
    procedure GetDecimalInput(InputKey: Text): Decimal
    var
        Token: JsonToken;
    begin
        CheckInitialized();
        if not InputJson.Get(InputKey, Token) then
            Error(KeyNotFoundErr, InputKey);
        exit(Token.AsValue().AsDecimal());
    end;

    /// <summary>
    /// Reads a boolean value from the chunk input by key.
    /// </summary>
    /// <param name="InputKey">The JSON key to look up.</param>
    /// <returns>The boolean value associated with the key.</returns>
    procedure GetBoolInput(InputKey: Text): Boolean
    var
        Token: JsonToken;
    begin
        CheckInitialized();
        if not InputJson.Get(InputKey, Token) then
            Error(KeyNotFoundErr, InputKey);
        exit(Token.AsValue().AsBoolean());
    end;

    /// <summary>
    /// Reads a JSON array from the chunk input by key.
    /// </summary>
    /// <param name="InputKey">The JSON key to look up.</param>
    /// <returns>The JSON array associated with the key.</returns>
    procedure GetInputArray(InputKey: Text): JsonArray
    var
        Token: JsonToken;
    begin
        CheckInitialized();
        if not InputJson.Get(InputKey, Token) then
            Error(KeyNotFoundErr, InputKey);
        exit(Token.AsArray());
    end;

    /// <summary>
    /// Checks whether this chunk has an items array (created by RunForList).
    /// </summary>
    /// <returns>True if the chunk contains a $Items key.</returns>
    procedure HasItems(): Boolean
    begin
        CheckInitialized();
        exit(InputJson.Contains('$Items'));
    end;

    /// <summary>
    /// Returns the items array for chunks created by RunForList.
    /// This is a convenience method for GetInputArray('$Items').
    /// </summary>
    /// <returns>The JSON array of items assigned to this chunk.</returns>
    procedure GetItems(): JsonArray
    begin
        exit(GetInputArray('$Items'));
    end;

    /// <summary>
    /// Indicates whether this chunk was created by RunForRecords and contains record-based input.
    /// </summary>
    /// <returns>True if the chunk carries record data; false otherwise.</returns>
    procedure IsRecordChunk(): Boolean
    begin
        CheckInitialized();
        exit(InputJson.Contains('$IsRecordChunk'));
    end;

    /// <summary>
    /// Opens a RecordRef positioned at the first record of this chunk's range.
    /// </summary>
    /// <param name="RecRef">The RecordRef that will be opened and positioned on the chunk's starting record.</param>
    /// <remarks>Only valid for chunks created by RunForRecords. Errors if called on a non-record chunk.</remarks>
    procedure GetRecordRef(var RecRef: RecordRef)
    begin
        if not IsRecordChunk() then
            Error(NotRecordChunkErr);

        AssertRangeUnchanged();
        RecRef.Open(GetIntInput('$TableNo'));
        GoToChunkStart(RecRef);
        RecordsVisited := 1;
    end;

    /// <summary>
    /// Moves to the next record of this chunk's range. Use it instead of RecRef.Next() to loop over the chunk.
    /// </summary>
    /// <param name="RecRef">The RecordRef returned by GetRecordRef.</param>
    /// <returns>True if RecRef is on the next record; false if the whole chunk has been visited.</returns>
    /// <remarks>Errors if the range changed while the chunk was processing, so that the chunk rolls back instead of processing another chunk's records.</remarks>
    procedure NextRecord(var RecRef: RecordRef): Boolean
    begin
        if not IsRecordChunk() then
            Error(NotRecordChunkErr);
        if RecordsVisited = 0 then
            Error(NoCurrentRecordErr);

        if RecordsVisited >= GetChunkSize() then
            exit(false);
        if RecRef.Next() = 0 then
            Error(RecordSetChangedErr);
        RecordsVisited += 1;

        // If a record entered or left the range, counting ends on the wrong
        // record. Check on arrival, before the worker can process it.
        if RecordsVisited = GetChunkSize() then
            if RecRef.GetPosition(false) <> GetTextInput('$EndPosition') then
                Error(RecordSetChangedErr);
        exit(true);
    end;

    /// <summary>
    /// Returns the number of records this chunk should process, based on its start and end index range.
    /// </summary>
    /// <returns>The count of records in this chunk's range.</returns>
    procedure GetChunkSize(): Integer
    begin
        exit(GetIntInput('$EndIndex') - GetIntInput('$StartIndex') + 1);
    end;

    /// <summary>
    /// Sets a single JSON object as the chunk's result, replacing any previously stored results.
    /// </summary>
    /// <param name="Result">The JSON object to store as the sole result.</param>
    procedure SetResult(Result: JsonObject)
    begin
        CheckInitialized();
        Clear(Results);
        Results.Add(Result);
    end;

    /// <summary>
    /// Appends a JSON object to the chunk's result list without clearing existing results.
    /// </summary>
    /// <param name="Result">The JSON object to append.</param>
    procedure AppendResult(Result: JsonObject)
    begin
        CheckInitialized();
        Results.Add(Result);
    end;

    local procedure AssertRangeUnchanged()
    var
        RangeRef: RecordRef;
        Steps: Integer;
    begin
        // Other chunks and users may change the table while this chunk waits to
        // start. Fail loudly unless the range still has the same start, end and size.
        RangeRef.Open(GetIntInput('$TableNo'));
        RangeRef.SetLoadFields(RangeRef.KeyIndex(1).FieldIndex(1).Number());
        GoToChunkStart(RangeRef);
        Steps := GetChunkSize() - 1;
        if Steps > 0 then
            if RangeRef.Next(Steps) <> Steps then
                Error(RecordSetChangedErr);
        if RangeRef.GetPosition(false) <> GetTextInput('$EndPosition') then
            Error(RecordSetChangedErr);
    end;

    local procedure GoToChunkStart(var RecRef: RecordRef)
    begin
        ApplyFilters(RecRef);

        // Get loads the sort key values but ignores filters. Find('=') then
        // confirms that the record is still inside the filtered set.
        RecRef.SetPosition(GetTextInput('$StartPosition'));
        if not RecRef.Get(RecRef.RecordId()) then
            Error(RecordSetChangedErr);
        if not RecRef.Find('=') then
            Error(RecordSetChangedErr);
    end;

    local procedure ApplyFilters(var RecRef: RecordRef)
    var
        Token: JsonToken;
        GroupView: JsonObject;
    begin
        foreach Token in GetInputArray('$FilterGroupViews') do begin
            GroupView := Token.AsObject();
            RecRef.FilterGroup(GroupView.GetInteger('Group'));
            RecRef.SetView(GroupView.GetText('View'));
        end;

        RecRef.FilterGroup(GetIntInput('$FilterGroup'));
        RecRef.SetView(GetTextInput('$FilterView'));
        RecRef.FilterGroup(0);
    end;

    local procedure CheckInitialized()
    begin
        if not IsInitialized then
            Error(NotInitializedErr);
    end;
}
