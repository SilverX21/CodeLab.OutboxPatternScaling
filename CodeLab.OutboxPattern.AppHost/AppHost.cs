var builder = DistributedApplication.CreateBuilder(args);

var db = builder.AddPostgres("postgres")
    .WithPgAdmin()
    .AddDatabase("outbox-db");

var rabbitMq = builder.AddRabbitMQ("rabbitmq")
    .WithManagementPlugin();

var seq = builder.AddSeq("seq")
    .ExcludeFromManifest()
    //.WithLifetime(ContainerLifetime.Persistent)
    .WithEnvironment("ACCEPT_EULA", "Y");

builder.AddProject<Projects.CodeLab_OutboxPattern_OutboxProcessing>("codelab-outboxpattern-outboxprocessing")
    .WithEnvironment("ConnectionStrings__OutboxDb", db) //here we add the postgres connection string to our environment
    .WithEnvironment("ConnectionStrings__Queue", rabbitMq) //here we add the rabbitMQ queue
    .WithReference(db)
    .WithReference(rabbitMq)
    .WithReference(seq)
    .WaitFor(db)
    .WaitFor(rabbitMq);

builder.Build().Run();