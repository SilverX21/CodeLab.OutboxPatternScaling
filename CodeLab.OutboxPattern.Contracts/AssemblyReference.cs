using System.Reflection;

namespace CodeLab.OutboxPattern.Contracts;

public static class AssemblyReference
{
    public static readonly Assembly Assembly = typeof(AssemblyReference).Assembly;
}