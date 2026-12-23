using Microsoft.Data.Sqlite;

namespace ServiceBusLite;

internal static class AmqpStorageError
{
    // SQLITE_BUSY (5) and SQLITE_LOCKED (6) are transient storage contention errors.
    public static bool IsBusy(SqliteException exception) => exception.SqliteErrorCode is 5 or 6;
}
