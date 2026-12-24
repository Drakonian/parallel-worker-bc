codeunit 99003 "PW Batch Cleanup"
{
    Access = Public;

    trigger OnRun()
    begin
        // Recover commits, so it must not run on top of a caller's pending changes.
        if not Database.IsInWriteTransaction() then
            RecoverOlderThan(24);
        CleanupOlderThan(24);
    end;

    procedure CleanupOlderThan(Hours: Integer)
    var
        Batch: Record "PW Batch";
    begin
        Batch.SetFilter(Status, '%1|%2|%3',
            "PW Batch Status"::Completed,
            "PW Batch Status"::PartialFailure,
            "PW Batch Status"::Failed);
        Batch.SetFilter("Completed At", '<>%1&<%2', 0DT, GetCutoff(Hours));
        // OnDelete on PW Batch removes the chunks.
        Batch.DeleteAll(true);
    end;

    local procedure RecoverOlderThan(Hours: Integer)
    var
        Batch: Record "PW Batch";
        Coordinator: Codeunit "PW Batch Coordinator";
        BatchIds: List of [Guid];
        BatchId: Guid;
    begin
        Batch.SetRange(Status, "PW Batch Status"::Running);
        Batch.SetFilter("Created At", '<%1', GetCutoff(Hours));
        if Batch.FindSet() then
            repeat
                BatchIds.Add(Batch.Id);
            until Batch.Next() = 0;

        foreach BatchId in BatchIds do
            Coordinator.Recover(BatchId);
    end;

    local procedure GetCutoff(Hours: Integer): DateTime
    var
        CutoffOffset: Duration;
    begin
        // Duration arithmetic — Hours * 3600000 as Integer overflows at ~596 hours.
        CutoffOffset := Hours;
        CutoffOffset := CutoffOffset * 3600000;
        exit(CurrentDateTime() - CutoffOffset);
    end;
}
