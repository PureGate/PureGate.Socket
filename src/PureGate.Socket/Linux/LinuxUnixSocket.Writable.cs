using System.Collections.Concurrent;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace PureGate.Socket.Linux;

// One Linux readiness thread serves descriptor writes and opt-in plain loopback connections.
// Registrations last for one wait. A unique token keeps late events from waking a reused fd.
public static partial class LinuxUnixSocket
{
  const int EpollCloseOnExec = 0x80000;
  const int EpollAdd = 1;
  const int EpollDelete = 2;
  const uint EpollIn = 0x001;
  const uint EpollOut = 0x004;
  const uint EpollOneShot = 1u << 30;
  const int EpollBatch = 64;
  const int EpollEventCapacity = 16;

  // struct epoll_event is packed on x86 and x86-64 (12 bytes, its data at offset 4) and naturally aligned
  // everywhere else (16 bytes, its data at offset 8).
  static readonly bool EpollEventPacked = RuntimeInformation.ProcessArchitecture is Architecture.X86 or Architecture.X64;
  static readonly ConcurrentDictionary<ulong, TaskCompletionSource> ReadinessWaiters = new();
  static readonly Lazy<int> ReadinessEpoll = new(StartReadinessThread);
  static long LastReadinessToken;
  static volatile IOException ReadinessFailure;

  internal static ValueTask WaitWritableAsync(SafeSocketHandle socket, CancellationToken cancellationToken) =>
      WaitReadyAsync(socket, EpollOut, cancellationToken);

  // Bound idle local registrations independently of descriptor writers. At capacity (or
  // if epoll is unavailable) the pipe simply issues its normal asynchronous read.
  internal const int LocalReadLimit = 64;
  static int LocalReads;

  internal static async ValueTask WaitReadableAsync(SafeSocketHandle socket, CancellationToken cancellationToken)
  {
    try
    {
      if (Interlocked.Increment(ref LocalReads) <= LocalReadLimit)
        await WaitReadyAsync(socket, EpollIn, cancellationToken).ConfigureAwait(false);
    }
    catch (IOException)
    {
      cancellationToken.ThrowIfCancellationRequested();
    }
    finally
    {
      Interlocked.Decrement(ref LocalReads);
    }
  }

  static async ValueTask WaitReadyAsync(SafeSocketHandle socket, uint events, CancellationToken cancellationToken)
  {
    cancellationToken.ThrowIfCancellationRequested();
    var epoll = ReadinessEpoll.Value;
    var token = (ulong)Interlocked.Increment(ref LastReadinessToken);
    var ready = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    ReadinessWaiters[token] = ready;
    var registered = false;
    try
    {
      // One-shot: the socket is reported once, and the registration is removed below either way.
      if (EpollControl(epoll, EpollAdd, socket, events | EpollOneShot, token) != 0)
        throw NativeError("epoll_ctl", Marshal.GetLastPInvokeError());
      registered = true;
      if (ReadinessFailure is { } failure)
        throw failure;
      using (cancellationToken.UnsafeRegister(
          static (state, token) => ((TaskCompletionSource)state).TrySetCanceled(token), ready))
        await ready.Task.ConfigureAwait(false);
    }
    finally
    {
      if (registered)
        EpollControl(epoll, EpollDelete, socket, 0, 0);
      ReadinessWaiters.TryRemove(token, out _);
    }
  }

  static int StartReadinessThread()
  {
    var epoll = EpollCreate(EpollCloseOnExec);
    if (epoll < 0)
      throw NativeError("epoll_create1", Marshal.GetLastPInvokeError());
    new Thread(() => RunReadinessThread(epoll)) { IsBackground = true, Name = "PureGate.Socket readiness" }.UnsafeStart();
    return epoll;
  }

  static unsafe void RunReadinessThread(int epoll)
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
        ReadinessFailure = NativeError("epoll_wait", error);
        foreach (var waiter in ReadinessWaiters.Values)
          waiter.TrySetException(ReadinessFailure);
        return;
      }

      for (var i = 0; i < count; i++)
      {
        var token = Unsafe.ReadUnaligned<ulong>(events + i * size + dataOffset);
        if (ReadinessWaiters.TryGetValue(token, out var ready))
          ready.TrySetResult();
      }
    }
  }

  static unsafe int EpollControl(int epoll, int operation, SafeSocketHandle socket, uint events, ulong token)
  {
    var entry = stackalloc byte[EpollEventCapacity];
    Unsafe.WriteUnaligned(entry, events);
    Unsafe.WriteUnaligned(entry + (EpollEventPacked ? 4 : 8), token);
    // Never hold the handle across an await. Closing a socket can wait for references
    // to drain, and automatically removes its registration from epoll.
    var held = false;
    try
    {
      socket.DangerousAddRef(ref held);
      return EpollCtl(epoll, operation, (int)socket.DangerousGetHandle(), entry);
    }
    catch (ObjectDisposedException) when (operation == EpollDelete)
    {
      return 0;
    }
    finally
    {
      if (held)
        socket.DangerousRelease();
    }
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
