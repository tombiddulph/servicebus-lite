using Amqp;
using Amqp.Framing;
using Microsoft.Data.Sqlite;
using static SQLitePCL.raw;

namespace ServiceBusLite;

internal static class AmqpStorageError
{
    public const string ServerBusy = "com.microsoft:server-busy";

    public static bool IsBusy(SqliteException exception) =>
        exception.SqliteErrorCode is SQLITE_BUSY or SQLITE_LOCKED;

    public static Error Create(SqliteException exception) => IsBusy(exception)
        ? new Error(ServerBusy) { Description = "Message storage is busy." }
        : new Error(ErrorCode.InternalError) { Description = "Message storage failed." };
}
