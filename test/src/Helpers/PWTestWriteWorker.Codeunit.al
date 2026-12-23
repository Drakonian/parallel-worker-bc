/// <summary>
/// Inserts a marker record, so tests can check whether the worker's changes were kept or rolled back.
/// </summary>
codeunit 99211 "PW Test Write Worker" implements "PW IParallel Worker"
{
    Access = Internal;

    procedure Execute(var Ctx: Codeunit "PW Chunk Context")
    var
        MarkerBatch: Record "PW Batch";
        Result: JsonObject;
    begin
        MarkerBatch.Id := CreateGuid();
        MarkerBatch."Company Name" := CopyStr(Ctx.GetTextInput('Marker'), 1, MaxStrLen(MarkerBatch."Company Name"));
        MarkerBatch.Insert();

        Sleep(Ctx.GetIntInput('SleepMs'));
        if Ctx.GetBoolInput('FailAfterWrite') then
            Error('Test error after write');

        Result.Add('Written', true);
        Ctx.SetResult(Result);
    end;
}
