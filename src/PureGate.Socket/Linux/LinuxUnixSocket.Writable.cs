using System.Collections.Concurrent;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace PureGate.Socket.Linux;

// Waiting until a Unix socket can take more bytes. Only the descriptor write path needs this: sendmsg with
// ancillary data has no asynchronous form in .NET, so when the send buffer is full the writer waits here
// instead of polling. One background thread serves every waiter through a private epoll instance, so a
// waiting writer holds no thread and wakes as soon as the kernel has room. (The socket stays registered
// with the runtime's own epoll as well; the two registrations do not interact.)
public static partial class LinuxUnixSocket
{
  const int EpollCloseOnExec = 0x80000;
  const int EpollAdd = 1;
  const int EpollDelete = 2;
  const uint EpollOut = 0x004;
  const uint EpollOneShot = 1u << 30;
  const int EpollBatch = 64;
  const int EpollEventCapacity = 16;

  // struct epoll_event is packed on x86 and x86-64 (12 bytes, its data at offset 4) and naturally aligned
  // everywhere else (16 bytes, its data at offset 8).
  static readonly bool EpollEventPacked = RuntimeInformation.ProcessArchitecture is Architecture.X86 or Architecture.X64;
  static readonly ConcurrentDictionary<ulong, TaskCompletionSource> WritableWaiters = new();
  static readonly Lazy<int> WritableEpoll = new(StartWritableThread);
  static long LastWritableToken;
  static volatile IOException WritableFailure;

  // Completes once the socket can take more bytes (or has failed, which the next send reports).
  internal static async ValueTask WaitWritableAsync(SafeSocketHandle socket, CancellationToken cancellationToken)
  {
    var epoll = WritableEpoll.Value;
    var token = (ulong)Interlocked.Increment(ref LastWritableToken);
    var writable = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    WritableWaiters[token] = writable;
    var held = false;
    var registered = false;
    var descriptor = -1;
    try
    {
      socket.DangerousAddRef(ref held);
      descriptor = (int)socket.DangerousGetHandle();
      // One-shot: the socket is reported once, and the registration is removed below either way.
      if (EpollControl(epoll, EpollAdd, descriptor, EpollOut | EpollOneShot, token) != 0)
        throw NativeError("epoll_ctl", Marshal.GetLastPInvokeError());
      registered = true;
      if (WritableFailure is { } failure)
        throw failure;
      using (cancellationToken.UnsafeRegister(
          static (state, token) => ((TaskCompletionSource)state).TrySetCanceled(token), writable))
        await writable.Task;
    }
    finally
    {
      if (registered)
        EpollControl(epoll, EpollDelete, descriptor, 0, 0);
      WritableWaiters.TryRemove(token, out _);
      if (held)
        socket.DangerousRelease();
    }
  }

  static int StartWritableThread()
  {
    var epoll = EpollCreate(EpollCloseOnExec);
    if (epoll < 0)
      throw NativeError("epoll_create1", Marshal.GetLastPInvokeError());
    new Thread(() => RunWritableThread(epoll)) { IsBackground = true, Name = "PureGate.Socket writable" }.Start();
    return epoll;
  }

  static unsafe void RunWritableThread(int epoll)
  {
    var size = EpollEventPacked ? 12 : 16;
    var dataOffset = EpollEventPacked ? 4 : 8;
    var events = stackalloc byte[EpollBatch * EpollEventCapacity];
    while (true)
    {
      var count = EpollWait(epoll, events, EpollBatch, -1);
      if (count < 0)
      {
        var error = Marshal.GetLastPInvokeError();
        if (error == Interrupted)
          continue;
        // Cannot happen with a valid epoll instance. Fail every waiter, and every later one, instead of
        // leaving them waiting: their connections close.
        WritableFailure = NativeError("epoll_wait", error);
        foreach (var waiter in WritableWaiters.Values)
          waiter.TrySetException(WritableFailure);
        return;
      }

      for (var i = 0; i < count; i++)
      {
        var token = Unsafe.ReadUnaligned<ulong>(events + i * size + dataOffset);
        if (WritableWaiters.TryGetValue(token, out var writable))
          writable.TrySetResult();
      }
    }
  }

  static unsafe int EpollControl(int epoll, int operation, int descriptor, uint events, ulong token)
  {
    var entry = stackalloc byte[EpollEventCapacity];
    Unsafe.WriteUnaligned(entry, events);
    Unsafe.WriteUnaligned(entry + (EpollEventPacked ? 4 : 8), token);
    return EpollCtl(epoll, operation, descriptor, entry);
  }

#if NET7_0_OR_GREATER
  [LibraryImport("libc", EntryPoint = "epoll_create1", SetLastError = true)]
  private static partial int EpollCreate(int flags);

  [LibraryImport("libc", EntryPoint = "epoll_ctl", SetLastError = true)]
  private static unsafe partial int EpollCtl(int epoll, int operation, int descriptor, byte* entry);

  [LibraryImport("libc", EntryPoint = "epoll_wait", SetLastError = true)]
  private static unsafe partial int EpollWait(int epoll, byte* events, int capacity, int timeout);
#else
  [DllImport("libc", EntryPoint = "epoll_create1", SetLastError = true)]
  private static extern int EpollCreate(int flags);

  [DllImport("libc", EntryPoint = "epoll_ctl", SetLastError = true)]
  private static unsafe extern int EpollCtl(int epoll, int operation, int descriptor, byte* entry);

  [DllImport("libc", EntryPoint = "epoll_wait", SetLastError = true)]
  private static unsafe extern int EpollWait(int epoll, byte* events, int capacity, int timeout);
#endif
}
