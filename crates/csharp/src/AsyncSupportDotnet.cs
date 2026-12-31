/**
 * Async exports that use the event loop of .NET, which waits for timers, sockets and other work besides the operations of
 * the component model. All exports of an instance share it.
 */

public static partial class AsyncSupport
{
    private static readonly Dictionary<int, CancellationTokenSource> s_cancellations = new();
    private static readonly AsyncLocal<ExportScope?> s_currentExport = new();

    // These are accessed via UnsafeAccessor until there is public API for them.
    [UnsafeAccessor(UnsafeAccessorKind.StaticMethod, Name = "StartWasiExport")]
    private static extern int StartWasiExport(Thread? thread, Task resultTask, Action? returnResult, Task completionTask);

    [UnsafeAccessor(UnsafeAccessorKind.StaticMethod, Name = "ContinueWasiExport")]
    private static extern int ContinueWasiExport(Thread? thread, int eventCode, int waitable, uint payload);

    [UnsafeAccessor(UnsafeAccessorKind.StaticMethod, Name = "RegisterWasiWaitable")]
    private static extern Task<uint> RegisterWasiWaitable(Thread? thread, int waitable, Func<int, uint> cancelOperation, CancellationToken cancellationToken);

    [DllImport("$root", EntryPoint = "[subtask-drop]"), WasmImportLinkage]
    private static extern void SubtaskDrop(int handle);

    /// <summary>Starts an async export.</summary>
    /// <param name="export">
    /// Runs the export. The task returns an action that returns the result to the caller, which only the export itself
    /// can do. The continuations of its tasks can run while another export has control.
    /// </param>
    /// <returns>What the export has to return.</returns>
    internal static int StartExport(Func<Task<Action>> export)
    {
        var scope = new ExportScope();
        ExportScope? outerScope = s_currentExport.Value;
        s_currentExport.Value = scope;
        Task<Action> resultTask;
        try
        {
            resultTask = export();
        }
        finally
        {
            s_currentExport.Value = outerScope;
        }

        return StartWasiExport(null, resultTask, () => resultTask.GetAwaiter().GetResult()(), scope.GetCompletionTask(resultTask));
    }

    public static int Callback(EventWaitable e)
    {
        return ContinueWasiExport(null, (int)e.EventCode, e.Waitable, e.Code);
    }

    internal static void Wait(int handle, WaitableInfoState waitableInfoState)
    {
        var source = new CancellationTokenSource();
        s_cancellations.Add(handle, source);

        // The loop takes the waitable out of its set before it cancels the operation.
        RegisterWasiWaitable(null, handle, CancelOperation, source.Token).ContinueWith(task =>
        {
            s_cancellations.Remove(handle);
            if (waitableInfoState.FutureStream is null)
            {
                SubtaskDrop(handle);
                waitableInfoState.SetResult(0);
            }
            else
            {
                waitableInfoState.Complete(new WaitableStatus(task.Result));
            }
        }, TaskContinuationOptions.ExecuteSynchronously);
    }

    internal static uint Cancel(int handle, Func<int, uint> cancelOperation)
    {
        if (!s_cancellations.TryGetValue(handle, out CancellationTokenSource? source))
        {
            return cancelOperation(handle);
        }

        uint result = 0;
        s_cancelOperation = waitable => result = cancelOperation(waitable);
        source.Cancel();
        s_cancelOperation = null;
        return result;
    }

    // Set while an operation is canceled.
    private static Func<int, uint>? s_cancelOperation;

    internal static uint CancelOperation(int waitable)
    {
        return s_cancelOperation!(waitable);
    }

    // An export can still write to a stream or future that it has returned, so it isn't complete before those are dropped.
    internal static void TrackWriter(WriterBase writer)
    {
        if (s_currentExport.Value is ExportScope scope)
        {
            scope.AddWriter();
            writer.Released = scope.RemoveWriter;
        }
    }

    private sealed class ExportScope
    {
        private TaskCompletionSource? writersDropped;
        private int writerCount;

        public void AddWriter()
        {
            writerCount++;
        }

        public void RemoveWriter()
        {
            if (--writerCount == 0)
            {
                writersDropped?.TrySetResult();
            }
        }

        public async Task GetCompletionTask(Task resultTask)
        {
            await resultTask;
            while (writerCount > 0)
            {
                writersDropped = new TaskCompletionSource();
                await writersDropped.Task;
            }
        }
    }
}
