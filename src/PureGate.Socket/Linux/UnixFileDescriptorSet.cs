using Microsoft.Win32.SafeHandles;

namespace PureGate.Socket.Linux;

// File descriptors that arrived with one frame. PureGate owns them until the application takes them; until
// then they count against the connection's MaxHeldUnixFileDescriptors, and whatever is not taken is closed.
// The finalizer only returns the count, for a reply the application never disposed: the handles have
// finalizers of their own that close the descriptors.
sealed class UnixFileDescriptorSet : IDisposable
{
  readonly UnixDescriptorStream Budget;
  SafeFileHandle[] Handles;

  internal UnixFileDescriptorSet(SafeFileHandle[] handles, UnixDescriptorStream budget)
  {
    Handles = handles;
    Budget = budget;
  }

  ~UnixFileDescriptorSet()
  {
    if (Handles is { } left)
      Budget.ReleaseHeld(left.Length);
  }

  internal int Count => Volatile.Read(ref Handles)?.Length ?? 0;

  // Hands the descriptors over: the caller owns them from now on. Empty once taken or closed.
  internal SafeFileHandle[] Take()
  {
    var taken = Interlocked.Exchange(ref Handles, null);
    if (taken is null)
      return [];
    GC.SuppressFinalize(this);
    Budget.ReleaseHeld(taken.Length);
    return taken;
  }

  // Closes the descriptors that were not taken.
  public void Dispose()
  {
    var left = Interlocked.Exchange(ref Handles, null);
    if (left is null)
      return;
    GC.SuppressFinalize(this);
    foreach (var handle in left)
      handle.Dispose();
    Budget.ReleaseHeld(left.Length);
  }
}
