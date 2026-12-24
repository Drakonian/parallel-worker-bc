codeunit 99204 "PW Test Helper"
{
    Access = Internal;

    procedure CreateBatch(Status: Enum "PW Batch Status"): Guid
    var
        Batch: Record "PW Batch";
    begin
        Batch.Id := CreateGuid();
        Batch.Status := Status;
        Batch."Created At" := CurrentDateTime();
        Batch."Company Name" := CompanyName();
        Batch.Insert();
        exit(Batch.Id);
    end;

    procedure CreateBatchEx(Status: Enum "PW Batch Status"; TotalChunks: Integer; CompletedChunks: Integer; FailedChunks: Integer): Guid
    var
        Batch: Record "PW Batch";
    begin
        Batch.Id := CreateGuid();
        Batch.Status := Status;
        Batch."Total Chunks" := TotalChunks;
        Batch."Completed Chunks" := CompletedChunks;
        Batch."Failed Chunks" := FailedChunks;
        Batch."Created At" := CurrentDateTime();
        Batch."Company Name" := CompanyName();
        Batch.Insert();
        exit(Batch.Id);
    end;

    procedure CreateBatchWithTimestamp(Status: Enum "PW Batch Status"; CompletedAt: DateTime): Guid
    var
        Batch: Record "PW Batch";
    begin
        Batch.Id := CreateGuid();
        Batch.Status := Status;
        Batch."Created At" := CurrentDateTime();
        Batch."Completed At" := CompletedAt;
        Batch."Company Name" := CompanyName();
        Batch.Insert();
        exit(Batch.Id);
    end;

    procedure CreateChunkWithPayload(BatchId: Guid; ChunkIndex: Integer; Payload: JsonObject)
    var
        Chunk: Record "PW Batch Chunk";
        OutStream: OutStream;
    begin
        Chunk."Batch Id" := BatchId;
        Chunk."Chunk Index" := ChunkIndex;
        Chunk.Status := "PW Chunk Status"::Pending;
        Chunk.Insert();

        Chunk."Input Payload".CreateOutStream(OutStream, TextEncoding::UTF8);
        Payload.WriteTo(OutStream);
        Chunk.Modify();
    end;

    procedure CreateChunkWithResult(BatchId: Guid; ChunkIndex: Integer; ResultArray: JsonArray)
    var
        Chunk: Record "PW Batch Chunk";
        OutStream: OutStream;
    begin
        Chunk."Batch Id" := BatchId;
        Chunk."Chunk Index" := ChunkIndex;
        Chunk.Status := "PW Chunk Status"::Completed;
        Chunk.Insert();

        Chunk."Result Payload".CreateOutStream(OutStream, TextEncoding::UTF8);
        ResultArray.WriteTo(OutStream);
        Chunk.Modify();
    end;

    procedure CreateChunkWithError(BatchId: Guid; ChunkIndex: Integer; ErrorMsg: Text; InputPayload: JsonObject)
    var
        Chunk: Record "PW Batch Chunk";
        OutStream: OutStream;
    begin
        Chunk."Batch Id" := BatchId;
        Chunk."Chunk Index" := ChunkIndex;
        Chunk.Status := "PW Chunk Status"::Failed;
        Chunk."Error Message" := CopyStr(ErrorMsg, 1, MaxStrLen(Chunk."Error Message"));
        Chunk.Insert();

        Chunk."Input Payload".CreateOutStream(OutStream, TextEncoding::UTF8);
        InputPayload.WriteTo(OutStream);
        Chunk.Modify();
    end;

    procedure CreateSimpleChunk(BatchId: Guid; ChunkIndex: Integer; Status: Enum "PW Chunk Status")
    var
        Chunk: Record "PW Batch Chunk";
    begin
        Chunk."Batch Id" := BatchId;
        Chunk."Chunk Index" := ChunkIndex;
        Chunk.Status := Status;
        Chunk.Insert();
    end;

    procedure CreateChunkWithSession(BatchId: Guid; ChunkIndex: Integer; Status: Enum "PW Chunk Status"; SessionId: Integer)
    var
        Chunk: Record "PW Batch Chunk";
    begin
        Chunk."Batch Id" := BatchId;
        Chunk."Chunk Index" := ChunkIndex;
        Chunk.Status := Status;
        Chunk."Session Id" := SessionId;
        Chunk."Server Instance Id" := ServiceInstanceId();
        Chunk.Insert();
    end;

    procedure CreateSourceBatches(CompanyFilter: Text[150]; Count: Integer; var SourceBatch: Record "PW Batch")
    var
        i: Integer;
    begin
        SourceBatch.Reset();
        SourceBatch.SetRange("Company Name", CompanyFilter);
        SourceBatch.DeleteAll();
        for i := 1 to Count do begin
            Clear(SourceBatch);
            SourceBatch.Id := CreateGuid();
            SourceBatch.Status := "PW Batch Status"::Pending;
            SourceBatch."Company Name" := CompanyFilter;
            SourceBatch.Insert();
        end;
        SourceBatch.Reset();
        SourceBatch.SetRange("Company Name", CompanyFilter);
    end;

    procedure BuildRecordPayload(var SourceBatch: Record "PW Batch"; StartIndex: Integer; EndIndex: Integer) Payload: JsonObject
    var
        SourceRef: RecordRef;
    begin
        SourceRef.GetTable(SourceBatch);
        Payload := BuildRecordRefPayload(SourceRef, StartIndex, EndIndex);
    end;

    procedure BuildRecordRefPayload(var SourceRef: RecordRef; StartIndex: Integer; EndIndex: Integer) Payload: JsonObject
    var
        FilterGroupViews: JsonArray;
    begin
        Payload.Add('$IsRecordChunk', true);
        Payload.Add('$TableNo', SourceRef.Number());
        Payload.Add('$FilterView', SourceRef.GetView(false));
        Payload.Add('$FilterGroup', 0);
        Payload.Add('$FilterGroupViews', FilterGroupViews);
        Payload.Add('$StartIndex', StartIndex);
        Payload.Add('$EndIndex', EndIndex);

        SourceRef.FindSet();
        if StartIndex > 1 then
            SourceRef.Next(StartIndex - 1);
        Payload.Add('$StartPosition', SourceRef.GetPosition(false));
        if EndIndex > StartIndex then
            SourceRef.Next(EndIndex - StartIndex);
        Payload.Add('$EndPosition', SourceRef.GetPosition(false));
    end;

    procedure CreateWorkerBatch(WorkerType: Enum "PW Worker Type"; TotalChunks: Integer) BatchId: Guid
    var
        Batch: Record "PW Batch";
    begin
        BatchId := CreateBatchEx("PW Batch Status"::Running, TotalChunks, 0, 0);
        Batch.Get(BatchId);
        Batch."Worker Type" := WorkerType;
        Batch.Modify();
    end;

    procedure BuildWritePayload(Marker: Text; SleepMs: Integer; FailAfterWrite: Boolean) Payload: JsonObject
    begin
        Payload.Add('Marker', Marker);
        Payload.Add('SleepMs', SleepMs);
        Payload.Add('FailAfterWrite', FailAfterWrite);
    end;

    procedure CountMarkers(Marker: Text): Integer
    var
        MarkerBatch: Record "PW Batch";
    begin
        MarkerBatch.SetRange("Company Name", Marker);
        exit(MarkerBatch.Count());
    end;

    procedure CreateChunkWithFullError(BatchId: Guid; ChunkIndex: Integer; ErrorText: Text)
    var
        Chunk: Record "PW Batch Chunk";
        OutStream: OutStream;
    begin
        Chunk."Batch Id" := BatchId;
        Chunk."Chunk Index" := ChunkIndex;
        Chunk.Status := "PW Chunk Status"::Failed;
        Chunk."Error Message" := CopyStr(ErrorText, 1, MaxStrLen(Chunk."Error Message"));
        Chunk.Insert();

        Chunk."Full Error Message".CreateOutStream(OutStream, TextEncoding::UTF8);
        OutStream.WriteText(ErrorText);
        Chunk.Modify();
    end;
}
