/// <summary>
/// Sample worker that counts records in a chunk range.
/// Demonstrates the RunForRecords pattern: GetRecordRef + NextRecord iteration.
/// </summary>
codeunit 99101 "PW Sample Record Counter" implements "PW IParallel Worker"
{
    Access = Internal;

    procedure Execute(var Ctx: Codeunit "PW Chunk Context")
    var
        RecRef: RecordRef;
        Count: Integer;
        Result: JsonObject;
    begin
        Ctx.GetRecordRef(RecRef);

        repeat
            Count += 1; //your slow process with Chunk of records
        until not Ctx.NextRecord(RecRef);

        Result.Add('ChunkIndex', Ctx.GetChunkIndex());
        Result.Add('RecordCount', Count);
        Ctx.SetResult(Result);
    end;
}
