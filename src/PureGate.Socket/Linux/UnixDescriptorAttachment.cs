using System.Runtime.InteropServices;
using PureGate.Socket.Framing;

namespace PureGate.Socket.Linux;

// File descriptors to send with one frame, borrowed from the application. Each handle holds one extra
// reference (DangerousAddRef) from the call that hands it over until the kernel has the descriptor, so the
// application may dispose its handles as soon as that call returns, and nothing is duplicated. The
// finalizer gives the references back for a reply that a handler built and then dropped.
sealed class UnixDescriptorAttachment
{
  SafeHandle[] Handles;

  UnixDescriptorAttachment(SafeHandle[] handles)
  {
    Handles = handles;
    Count = handles.Length;
  }

  ~UnixDescriptorAttachment() => Release();

  internal int Count { get; }

  // The borrowed handles; valid until Release.
  internal ReadOnlySpan<SafeHandle> Span => Handles;

  // Takes a reference on each handle, or returns null for none. Throws, holding nothing, for more than
  // MaxDescriptorsPerFrame handles, a null or closed handle, or one that holds no file descriptor.
  internal static UnixDescriptorAttachment Borrow(ReadOnlySpan<SafeHandle> descriptors, string parameterName)
  {
    if (descriptors.IsEmpty)
      return null;
    if (!OperatingSystem.IsLinux())
      throw new PlatformNotSupportedException("File descriptor passing requires Linux.");
    if (descriptors.Length > SocketWire.MaxDescriptorsPerFrame)
      throw new ArgumentOutOfRangeException(parameterName, $"At most {SocketWire.MaxDescriptorsPerFrame} file descriptors go with one message.");

    var handles = new SafeHandle[descriptors.Length];
    var held = 0;
    try
    {
      for (var i = 0; i < handles.Length; i++)
      {
        var handle = descriptors[i] ?? throw new ArgumentNullException(parameterName);
        var added = false;
        handle.DangerousAddRef(ref added);
        handles[i] = handle;
        held = i + 1;
        if (handle.IsInvalid || (ulong)handle.DangerousGetHandle().ToInt64() > int.MaxValue)
          throw new ArgumentException("Every handle must hold an open file descriptor.", parameterName);
      }
    }
    catch
    {
      for (var i = 0; i < held; i++)
        handles[i].DangerousRelease();
      throw;
    }

    return new UnixDescriptorAttachment(handles);
  }

  // Gives the references back, once. The handles are then the application's alone again.
  internal void Release()
  {
    var handles = Interlocked.Exchange(ref Handles, null);
    if (handles is null)
      return;
    GC.SuppressFinalize(this);
    foreach (var handle in handles)
      handle.DangerousRelease();
  }
}
