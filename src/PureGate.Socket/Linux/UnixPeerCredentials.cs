namespace PureGate.Socket.Linux;

/// <summary>The remote identity reported by the Linux kernel for a Unix domain connection.</summary>
public sealed class UnixPeerCredentials
{
  internal UnixPeerCredentials(int processId, uint userId, uint groupId, uint[] supplementaryGroups)
  {
    ProcessId = processId;
    UserId = userId;
    GroupId = groupId;
    if (supplementaryGroups is not null)
      SupplementaryGroups = Array.AsReadOnly(supplementaryGroups);
  }

  public int ProcessId { get; }
  public uint UserId { get; }
  public uint GroupId { get; }

  /// <summary>Null when supplementary groups were not requested.</summary>
  public IReadOnlyList<uint> SupplementaryGroups { get; }
}
