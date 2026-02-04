using System.Text.Json;
using Dapper;
using MassTransit;
using Npgsql;

namespace CodeLab.OutboxPattern.OutboxProcessing.Outbox;

internal sealed class OutboxProcessor(NpgsqlDataSource dataSource, IPublishEndpoint publishEndpoint)
{
    //the first thing we can do to optimize the performance is to up the batch size
    //this will enable more messages per batch to be consumed
    private const int BatchSize = 1000;

    public async Task<int> Execute(CancellationToken cancellationToken = default)
    {
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        //here we will get the messages that we have in the database
        var messages = (await connection.QueryAsync<OutboxMessage>(
            """
            SELECT *
            FROM outbox_messages
            WHERE processed_on_utc IS NULL
            ORDER BY occurred_on_utc LIMIT @BatchSize
            """,
            new { BatchSize },
            transaction: transaction)).AsList();

        foreach (var message in messages)
        {
            try
            {
                var messageType = Contracts.AssemblyReference.Assembly.GetType(message.Type)!;
                var deserializedMessage = JsonSerializer.Deserialize(message.Content, messageType)!;

                //here we will publish it to rabbitMQ
                await publishEndpoint.Publish(deserializedMessage, cancellationToken);

                //then we will update our message
                await connection.ExecuteAsync(
                    """
                    UPDATE outbox_messages
                    SET processed_on_utc = @ProcessedOnUtc
                    WHERE id = @Id
                    """,
                    new { ProcessedOnUtc = DateTime.UtcNow, message.Id },
                    transaction: transaction);
            }
            catch (Exception ex)
            {
                await connection.ExecuteAsync(
                    """
                    UPDATE outbox_messages
                    SET processed_on_utc = @ProcessedOnUtc, error = @Error
                    WHERE id = @Id
                    """,
                    new { ProcessedOnUtc = DateTime.UtcNow, Error = ex.ToString(), message.Id },
                    transaction: transaction);
            }
        }

        await transaction.CommitAsync(cancellationToken);

        return messages.Count;
    }
}