/**
 * Helpers for the async support.
 */

public enum EventCode {
  None = 0,
  Subtask = 1,
  StreamRead = 2,
  StreamWrite = 3,
  FutureRead = 4,
  FutureWrite = 5,
  Cancel = 6,
}

public enum CallbackCode : int
{
    Exit = 0,
    Yield = 1,
    Wait = 2,
    // TODO:
    //#define TEST_CALLBACK_CODE_WAIT(set) (2 | (set << 4))
}

public enum CancelCode : uint
{
    Completed = 0,
    Dropped = 1,
    Cancelled = 2,
}

public static partial class AsyncSupport
{
    /// <summary>
    /// Completes the task of an async import when its subtask returns.
    /// </summary>
    /// <param name="onCompleted">
    /// Frees the memory of the parameters and the result. The callee can use both until it returns.
    /// </param>
    internal static Task TaskFromStatus(uint status, Action? onCompleted = null)
    {
        return TaskFromStatus<int>(status, static () => 0, onCompleted);
    }

    public static Task<T> TaskFromStatus<T>(uint status, Func<T> liftFunc, Action? onCompleted = null)
    {
        var subtaskStatus = new SubtaskStatus(status);
        var tcs = new TaskCompletionSource<T>();

        if (subtaskStatus.IsStarting || subtaskStatus.IsStarted)
        {
            var intTaskCompletionSource = new TaskCompletionSource<int>();
            intTaskCompletionSource.Task.ContinueWith(_ => Complete(), TaskContinuationOptions.ExecuteSynchronously);
            Wait(subtaskStatus.Handle, new WaitableInfoState(intTaskCompletionSource));
        }
        else if (subtaskStatus.IsReturned)
        {
            Complete();
        }
        else
        {
            throw new Exception($"unexpected subtask status: {status}");
        }

        return tcs.Task;

        void Complete()
        {
            T result;
            try
            {
                result = liftFunc();
            }
            catch (Exception e)
            {
                onCompleted?.Invoke();
                tcs.SetException(e);
                return;
            }

            onCompleted?.Invoke();
            tcs.SetResult(result);
        }
    }
}


/**
 * Future/Stream VTable delegate types.
 */
public delegate ulong New();
public delegate uint FutureRead(int handle, IntPtr buffer);
public delegate void DropReader(int handle);
public delegate void DropWriter(int handle);
public delegate uint FutureWrite(int handle, IntPtr buffer);

public delegate uint StreamWrite(int handle, IntPtr buffer, uint length);
public delegate uint StreamRead(int handle, IntPtr buffer, uint length);
/// Lifts the first <paramref name="count"/> values from canonical ABI memory at <paramref name="buffer"/>
/// into <paramref name="resultBuffer"/>.
public delegate Array Lift(IntPtr buffer, Array resultBuffer, int count);
/// Lowers the first <paramref name="count"/> values of <paramref name="payload"/> to canonical ABI memory at
/// <paramref name="buffer"/>. The cleanups free what the values point to.
public delegate void Lower(Array payload, IntPtr buffer, int count, List<Action> cleanups);
public delegate uint CancelRead(int handle);
public delegate uint CancelWrite(int handle);

public interface ICancelable
{
    uint Cancel();
}

public class CancelableRead(IVTable cancelableVTable, int handle) : ICancelable
{
    public uint Cancel()
    {
        return AsyncSupport.Cancel(handle, cancelableVTable.CancelRead);
    }
}

public class CancelableWrite(IVTable cancelableVTable, int handle) : ICancelable
{
    public uint Cancel()
    {
        return AsyncSupport.Cancel(handle, cancelableVTable.CancelWrite);
    }
}

/// <summary>
/// Common to all VTables.
/// </summary>
public interface IVTable
{
    uint CancelRead(int handle);
    uint CancelWrite(int handle);
    uint Size { get; set; }
    uint Align { get; set; }
}

public struct FutureVTable : IVTable
{
    // Generated code even if we are not using futures, so disable the warning.
#pragma warning disable 649
    internal New New;
    internal FutureRead Read;
    internal FutureWrite Write;
    internal DropReader DropReader;
    internal DropWriter DropWriter;
    internal Lift? Lift;
    internal Lower? Lower;
    internal CancelWrite CancelWriteDelegate;
    internal CancelRead CancelReadDelegate;
#pragma warning disable 649

    // The size and alignment of the buffer.
    public uint Size { get; set; }
    public uint Align { get; set; }
    public uint CancelRead(int handle)
    {
        return CancelReadDelegate(handle);
    }

    public uint CancelWrite(int handle)
    {
        return CancelWriteDelegate(handle);
    }
}

public struct StreamVTable : IVTable
{
    // Generated code even if we are not using streams, so disable the warning.
#pragma warning disable 649
    internal New New;
    internal StreamRead Read;
    internal StreamWrite Write;
    internal DropReader DropReader;
    internal DropWriter DropWriter;
    internal Lift? Lift;
    internal Lower? Lower;
    internal CancelWrite CancelWriteDelegate;
    internal CancelRead CancelReadDelegate;
#pragma warning disable 649

    // The size and alignment of the buffer.
    public uint Size { get; set; }
    public uint Align { get; set; }

    public uint CancelRead(int handle)
    {
        return CancelReadDelegate(handle);
    }

    public uint CancelWrite(int handle)
    {
        return CancelWriteDelegate(handle);
    }
}

internal interface IFutureStream : IDisposable
{
    // Called when notified the other side is dropped.
    void OtherSideDropped();
}

public static class FutureHelpers
{
    /// Helper function to create a new read/write pair for a component model
    /// future.
    internal static (FutureReader, FutureWriter) RawFutureNew(FutureVTable vtable)
    {
        var packed = vtable.New();
        var readerHandle = (int)(packed & 0xFFFFFFFF);
        var writerHandle = (int)(packed >> 32);

        return (new FutureReader(readerHandle, vtable), new FutureWriter(writerHandle, vtable));
    }

    internal static (FutureReader<T>, FutureWriter<T>) RawFutureNew<T>(FutureVTable vtable)
    {
        var packed = vtable.New();
        var readerHandle = (int)(packed & 0xFFFFFFFF);
        var writerHandle = (int)(packed >> 32);

        return (new FutureReader<T>(readerHandle, vtable), new FutureWriter<T>(writerHandle, vtable));
    }

    /// Helper function to create a new read/write pair for a component model
    /// stream.
    internal static (StreamReader, StreamWriter) RawStreamNew(StreamVTable vtable)
    {
        var packed = vtable.New();
        var readerHandle = (int)(packed & 0xFFFFFFFF);
        var writerHandle = (int)(packed >> 32);

        return (new StreamReader(readerHandle, vtable), new StreamWriter(writerHandle, vtable));
    }

    internal static (StreamReader<T>, StreamWriter<T>) RawStreamNew<T>(StreamVTable vtable)
    {
        var packed = vtable.New();
        var readerHandle = (int)(packed & 0xFFFFFFFF);
        var writerHandle = (int)(packed >> 32);

        return (new StreamReader<T>(readerHandle, vtable), new StreamWriter<T>(writerHandle, vtable));
    }
}

public abstract class ReaderBase : IFutureStream
{
    private bool writerDropped;

    internal ReaderBase(int handle)
    {
        Handle = handle;
    }

    internal int Handle { get; private set; }

    internal int TakeHandle()
    {
        if (Handle == 0)
        {
            throw new InvalidOperationException("Handle already taken");
        }
        var handle = Handle;
        Handle = 0;
        return handle;
    }

    protected unsafe IntPtr GetBuffer<T>(int length, T[]? userBuffer, IVTable vTable, List<Action> cleanups)
    {
        // Primitives have the same layout in C# and the canonical ABI, so their array can be pinned
        // and used directly. Any other type (records, variants, results, strings, ...) has a
        // different managed layout, and Result<,> and friends hold references so cannot be pinned:
        // they go through native memory and the vtable's Lift/Lower, which the generator emits for
        // every non-primitive payload.
        if (typeof(T).IsPrimitive)
        {
            T[] buffer;
            // For Streams, the user passes the buffer, so use that.
            if(userBuffer != null)
            {
                buffer = userBuffer;
            }
            else
            {
                buffer = new T[length];
            }
            var handle = GCHandle.Alloc(buffer, GCHandleType.Pinned);
            cleanups.Add(() => handle.Free());
            return handle.AddrOfPinnedObject();
        }
        else
        {
            System.Diagnostics.Debug.Assert(vTable.Size > 0, $"Did not compute size for {typeof(T)}.");
            IntPtr bufferPtr = (IntPtr)global::System.Runtime.InteropServices.NativeMemory.AlignedAlloc(vTable.Size * (uint)length, vTable.Align);
            cleanups.Add(() => global::System.Runtime.InteropServices.NativeMemory.AlignedFree((void*)bufferPtr));
            return bufferPtr;
        }
    }

    // Lifts one future value. Primitives were read into the pinned array GetBuffer returned, so copy
    // that value; anything else goes through the vtable's Lift.
    protected unsafe T[] LiftBuffer<T>(IntPtr buffer, T[] resultBuffer, Lift? liftFunc)
    {
        if (typeof(T).IsPrimitive)
        {
            resultBuffer[0] = *(T*)buffer;
        }
        else
        {
            liftFunc!(buffer, resultBuffer, 1);
        }

        return resultBuffer;
    }

    internal abstract uint VTableRead(IntPtr bufferPtr, int length);

    internal ComponentTask<int> ReadInternal(IntPtr buffer, int length, IVTable vtable)
    {
        if (Handle == 0)
        {
            throw new InvalidOperationException("Handle already taken");
        }

        if (writerDropped)
        {
            throw new StreamDroppedException();
        }

        var task = new ComponentTask<int>(new CancelableRead(vtable, Handle));
        var state = new WaitableInfoState(task, this);
        var status = new WaitableStatus(VTableRead(buffer, length));
        if (status.IsBlocked)
        {
            AsyncSupport.Wait(Handle, state);
        }
        else
        {
            state.Complete(status);
        }

        return task;
    }

    void IFutureStream.OtherSideDropped()
    {
        writerDropped = true;
    }

    internal abstract void VTableDrop();

    void Dispose(bool _disposing)
    {
        // Free unmanaged resources if any.
        if (Handle != 0)
        {
            VTableDrop();
            Handle = 0;
        }
    }

    public void Dispose()
    {
        Dispose(true);
        GC.SuppressFinalize(this);
    }

    ~ReaderBase()
    {
        Dispose(false);
    }
}

public class FutureReader : ReaderBase
{
    internal FutureReader(int handle, FutureVTable vTable) : base(handle)
    {
        VTable = vTable;
    }

    internal FutureVTable VTable { get; private set; }

    public ComponentTask Read()
    {
        return ReadInternal(IntPtr.Zero, 0, VTable);
    }

    internal override uint VTableRead(IntPtr ptr, int length)
    {
        return VTable.Read(Handle, ptr);
    }

    internal override void VTableDrop()
    {
        VTable.DropReader(Handle);
    }
}

public class FutureReader<T>(int handle, FutureVTable vTable) : ReaderBase(handle)
{
    public FutureVTable VTable { get; private set; } = vTable;

    public ComponentTask<T> Read()
    {
        var cleanups = new List<Action>();
        var buf = GetBuffer<T>(1, null /* We need the buffer created for us */, VTable, cleanups);
        ComponentTask<int> internalTask = ReadInternal(buf, 1, VTable);

        // Wrap the task so we can return a T and not the number of Ts read
        ComponentTask<T> readTask = new(new DelegatingCancelable(internalTask));

        internalTask.ContinueWith(it =>
        {
            if (it.IsCompletedSuccessfully)
            {
                try
                {
                    readTask.SetResult(LiftBuffer(buf, new T[1], VTable.Lift)[0]);
                }
                catch(Exception e)
                {
                    readTask.SetException(e);
                }
            }
            else if (it.IsCanceled)
            {
                readTask.TrySetCanceled();
            }
            else
            {
                readTask.SetException(it.Exception!.InnerException!);
            }

            foreach(var cleanup in cleanups)
            {
                cleanup();
            }
        });
        return readTask;
    }

    class DelegatingCancelable : ICancelable
    {
        private ComponentTask innerTask;

        internal DelegatingCancelable(ComponentTask innerTask)
        {
            this.innerTask = innerTask;
        }

        uint ICancelable.Cancel()
        {
            var cancelVal = innerTask.Cancel();
            return (uint)cancelVal;
        }
    }

    internal override uint VTableRead(IntPtr ptr, int length)
    {
        return VTable.Read(Handle, ptr);
    }

    internal override void VTableDrop()
    {
        VTable.DropReader(Handle);
    }
}

public class StreamReader : ReaderBase
{
    public StreamReader(int handle, StreamVTable vTable) : base(handle)
    {
        VTable = vTable;
    }

    public StreamVTable VTable { get; private set; }

    public ComponentTask Read(int length)
    {
        return ReadInternal(IntPtr.Zero, length, VTable);
    }

    internal override uint VTableRead(IntPtr ptr, int length)
    {
        return VTable.Read(Handle, ptr, (uint)length);
    }

    internal override void VTableDrop()
    {
        VTable.DropReader(Handle);
    }
}

public class StreamReader<T>(int handle, StreamVTable vTable) :  ReaderBase(handle)
{
    public StreamVTable VTable { get; private set; } = vTable;

    public ComponentTask<int> Read(T[] resultBuffer)
    {
        var cleanups = new List<Action>();
        var buf = GetBuffer<T>(resultBuffer.Length, resultBuffer, VTable, cleanups);

        var task = ReadInternal(buf, resultBuffer.Length, VTable);
        task.ContinueWith(it =>
        {
            if (it.IsCompletedSuccessfully)
            {
                // Primitives were read straight into resultBuffer, and have no Lift.
                VTable.Lift?.Invoke(buf, resultBuffer, it.Result);
            }

            foreach(var cleanup in cleanups)
            {
                cleanup();
            }
        });

        return task;
    }

    internal override uint VTableRead(IntPtr ptr, int length)
    {
        return VTable.Read(Handle, ptr, (uint)length);
    }

    internal override void VTableDrop()
    {
        VTable.DropReader(Handle);
    }
}

public abstract class WriterBase : IFutureStream
{
    private bool readerDropped;
    private bool hasWritten;

    internal WriterBase(int handle)
    {
        Handle = handle;
        AsyncSupport.TrackWriter(this);
    }

    // Called once when the writer is dropped or its handle is given to somebody else.
    internal Action? Released { get; set; }

    private void Release()
    {
        Handle = 0;
        Action? released = Released;
        Released = null;
        released?.Invoke();
    }

    internal int Handle { get; private set; }

    internal int TakeHandle()
    {
        if (Handle == 0)
        {
            throw new InvalidOperationException("Handle already taken");
        }
        var handle = Handle;
        Release();
        return handle;
    }

    internal abstract uint VTableWrite(IntPtr bufferPtr, int length);

    // A future can't be dropped before its value has been written.
    internal abstract bool MustWrite { get; }

    internal ComponentTask<int> WriteInternal(Func<List<Action>, nint> lowerPayload, int length, IVTable cancelable)
    {
        if (Handle == 0)
        {
            throw new InvalidOperationException("Handle already taken");
        }

        if (readerDropped)
        {
            throw new StreamDroppedException();
        }
        var cleanups = new List<Action>();
        nint bufferPtr = lowerPayload(cleanups);

        var task = new ComponentTask<int>(new CancelableWrite(cancelable, Handle));
        task.ContinueWith(t =>
        {
            foreach (var cleanup in cleanups)
            {
                cleanup();
            }

            if (t.IsCanceled)
            {
                hasWritten = false;
            }
        });

        var state = new WaitableInfoState(task, this);
        var status = new WaitableStatus(VTableWrite(bufferPtr, length));
        hasWritten = true;
        if (status.IsBlocked)
        {
            AsyncSupport.Wait(Handle, state);
        }
        else
        {
            state.Complete(status);
        }

        return task;
    }

    // The buffer has to stay valid until the other side has read from it.
    internal static unsafe nint LowerPayload<T>(T[] payload, Lower? lower, IVTable vtable, List<Action> cleanups)
    {
        if (lower == null)
        {
            var handle = GCHandle.Alloc(payload, GCHandleType.Pinned);
            cleanups.Add(() => handle.Free());
            return handle.AddrOfPinnedObject();
        }

        var buffer = (nint)NativeMemory.AlignedAlloc(vtable.Size * (uint)payload.Length, Math.Max(vtable.Align, 1));
        lower(payload, buffer, payload.Length, cleanups);
        cleanups.Add(() => NativeMemory.AlignedFree((void*)buffer));
        return buffer;
    }

    void IFutureStream.OtherSideDropped()
    {
        readerDropped = true;
    }

    internal abstract void VTableDrop();

    void Dispose(bool _disposing)
    {
        // Free unmanaged resources if any.
        if (Handle != 0 && (hasWritten || !MustWrite))
        {
            VTableDrop();
            Release();
        }
    }

    public void Dispose()
    {
        Dispose(true);
        GC.SuppressFinalize(this);
    }

    ~WriterBase()
    {
        Dispose(false);
    }
}

public class FutureWriter(int handle, FutureVTable vTable) : WriterBase(handle)
{
    internal override bool MustWrite => true;

    public FutureVTable VTable { get; private set; } = vTable;

    public ComponentTask<int> Write()
    {
        return WriteInternal(_ => 0, 0, VTable);
    }

    internal override uint VTableWrite(IntPtr bufferPtr, int length)
    {
        return VTable.Write(Handle, bufferPtr);
    }

    internal override void VTableDrop()
    {
        VTable.DropWriter(Handle);
    }
}

public class FutureWriter<T>(int handle, FutureVTable vTable) : WriterBase(handle)
{
    internal override bool MustWrite => true;

    public FutureVTable VTable { get; private set; } = vTable;

    public ComponentTask<int> Write(T payload)
    {
        return WriteInternal(cleanups => LowerPayload(new T[] { payload }, VTable.Lower, VTable, cleanups), 1, VTable);
    }

    internal override uint VTableWrite(IntPtr bufferPtr, int length)
    {
        return VTable.Write(Handle, bufferPtr);
    }

    internal override void VTableDrop()
    {
        VTable.DropWriter(Handle);
    }
}

public class StreamWriter(int handle, StreamVTable vTable) : WriterBase(handle)
{
    internal override bool MustWrite => false;

    public StreamVTable VTable { get; private set; } = vTable;

    public ComponentTask<int> Write()
    {
        return WriteInternal(_ => 0, 0, VTable);
    }

    internal override uint VTableWrite(IntPtr bufferPtr, int length)
    {
        return VTable.Write(Handle, bufferPtr, (uint)length);
    }

    internal override void VTableDrop()
    {
        VTable.DropWriter(Handle);
    }
}

public class StreamWriter<T>(int handle, StreamVTable vTable) : WriterBase(handle)
{
    internal override bool MustWrite => false;

    public StreamVTable VTable { get; private set; } = vTable;

    public ComponentTask<int> Write(T[] payload)
    {
        return WriteInternal(cleanups => LowerPayload(payload, VTable.Lower, VTable, cleanups), payload.Length, VTable);
    }

    internal override uint VTableWrite(IntPtr bufferPtr, int length)
    {
        return VTable.Write(Handle, bufferPtr, (uint)length);
    }

    internal override void VTableDrop()
    {
        VTable.DropWriter(Handle);
    }
}

internal struct WaitableInfoState
{
    internal WaitableInfoState(ComponentTask<int> componentTaskInt, IFutureStream futureStream)
    {
        this.componentTaskInt = componentTaskInt;
        FutureStream = futureStream;        
    }

    internal WaitableInfoState(TaskCompletionSource<int> taskCompletionSource)
    {
        this.taskCompletionSource = taskCompletionSource;
    }

    // Completes a read or write. What was transferred before the other side was dropped counts, so only the next
    // operation fails then.
    internal void Complete(WaitableStatus status)
    {
        if (status.IsDropped)
        {
            FutureStream!.OtherSideDropped();
        }

        if (status.IsCancelled && status.Count == 0)
        {
            componentTaskInt!.TrySetCanceled();
        }
        else if (status.IsDropped && status.Count == 0)
        {
            SetException(new StreamDroppedException());
        }
        else
        {
            SetResult((int)status.Count);
        }
    }

    internal void SetResult(int count)
    {
        if (taskCompletionSource != null)
        {
            taskCompletionSource.SetResult(count);
        }
        else if (componentTask != null)
        {
            componentTask.SetResult();
        }
        else if (componentTaskInt != null)
        {
            componentTaskInt.SetResult(count);
        }
        else
        {
            throw new InvalidOperationException("No component task associated with this WaitableInfoState.");
        }
    }

    internal void SetException(Exception e)
    {
        if (componentTask != null)
        {
            componentTask.SetException(e);
        }
        else
        {
            componentTaskInt.SetException(e);
        }
    }

    // We have a taskCompletionSource for an async function, a ComponentTask for a future or stream.
    private TaskCompletionSource<int>? taskCompletionSource;
    private ComponentTask? componentTask;
    private ComponentTask<int>? componentTaskInt;
    internal IFutureStream? FutureStream;
}

public class StreamDroppedException : Exception
{
    public StreamDroppedException() : base()
    {
    }

    public StreamDroppedException(string message) : base(message)
    {
    }
}

public abstract class ComponentTask
{
    protected readonly ICancelable cancelableVTable;
    private bool canCancel = true;

    internal ComponentTask(ICancelable? cancelableVTable = null)
    {
        this.cancelableVTable = cancelableVTable;
    }

    public abstract Task Task { get; }

    public abstract bool IsCompleted { get; }

    public CancelCode Cancel()
    {
        if(!canCancel)
        {
            return CancelCode.Completed;
        }

        if(cancelableVTable == null)
        {
            throw new InvalidOperationException("Cannot cancel a task that was created as completed with a result.");
        }

        // What was transferred before the cancellation counts.
        var status = new WaitableStatus(cancelableVTable.Cancel());
        TrySetCanceled();
        return (CancelCode)status.State;
    }

    public abstract void SetCanceled();

    internal abstract bool TrySetCanceled();

    public virtual void SetResult()
    {
        canCancel = false;
    }

    public abstract void SetException(Exception e);

    public static ComponentTask FromResult()
    {
        var task = new ComponentTask<int>();
        task.SetResult(0);
        return task;
    }

    /// <summary>
    /// Makes the class directly awaitable.
    /// </summary>
    public TaskAwaiter GetAwaiter()
    {
        return Task.GetAwaiter();
    }
}

public class ComponentTask<T> : ComponentTask
{
    private readonly TaskCompletionSource<T> tcs;

    internal ComponentTask(ICancelable? cancelableVTable = null) : base(cancelableVTable)
    {
        tcs = new TaskCompletionSource<T>();
    }

    public override Task Task => tcs.Task;

    public override bool IsCompleted => tcs.Task.IsCompleted;

    public Task ContinueWith(Action<Task<T>> continuationAction)
    {
        return tcs.Task.ContinueWith(continuationAction, TaskContinuationOptions.ExecuteSynchronously);
    }

    public void SetResult(T result) 
    {
        SetResult();
        tcs.SetResult(result);
    }

    public static ComponentTask<T> FromResult(T result)
    {
        var task = new ComponentTask<T>();
        task.SetResult(result);
        return task;
    }

    public override void SetCanceled()
    {
        tcs.SetCanceled();
    }

    internal override bool TrySetCanceled()
    {
        return tcs.TrySetCanceled();
    }

    public override void SetException(Exception e)
    {
        tcs.SetException(e);
    }

    /// <summary>
    /// Makes the class directly awaitable.
    /// </summary>
    public new TaskAwaiter<T> GetAwaiter()
    {
        return tcs.Task.GetAwaiter();
    }
            
    public T Result => tcs.Task.Result;
}