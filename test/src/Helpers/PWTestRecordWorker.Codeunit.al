codeunit 99208 "PW Test Record Worker" implements "PW IParallel Worker"
{
    Access = Internal;

    procedure Execute(var Ctx: Codeunit "PW Chunk Context")
    var
        RecRef: RecordRef;
        Count: Integer;
        Positions: JsonArray;
        Result: JsonObject;
    begin
        Ctx.GetRecordRef(RecRef);

        repeat
            Count += 1;
            Positions.Add(RecRef.GetPosition(false));
        until not Ctx.NextRecord(RecRef);

        Result.Add('ChunkIndex', Ctx.GetChunkIndex());
        Result.Add('RecordCount', Count);
        Result.Add('Positions', Positions);
        Ctx.SetResult(Result);
    end;
}
