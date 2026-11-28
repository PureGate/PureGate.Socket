using Microsoft.Win32.SafeHandles;
using PureGate.Socket.Linux;

namespace PureGate.Socket.Protocol;

/// <summary>
/// The result of a request sent with <c>RequestWithFileDescriptorsAsync</c>, and the file descriptors its
/// reply brought. Dispose it to close any descriptors that were not taken.
/// </summary>
public sealed class SocketDescriptorReply : IDisposable
{
  readonly UnixFileDescriptorSet Descriptors;

  internal SocketDescriptorReply(SocketRequestResult result)
  {
    Result = result;
    Descriptors = result.Descriptors;
  }

  public SocketRequestResult Result { get; }

  /// <summary>The number of file descriptors the reply brought that have not been taken.</summary>
  public int FileDescriptorCount => Descriptors?.Count ?? 0;

  /// <summary>Takes the file descriptors the reply brought; the caller owns and disposes them.</summary>
  public SafeFileHandle[] TakeFileDescriptors() => Descriptors?.Take() ?? [];

  /// <summary>Closes the file descriptors that were not taken.</summary>
  public void Dispose() => Descriptors?.Dispose();
}
