# mongorpc-go

Go client for [MongoRPC](https://github.com/mongorpc/mongorpc), the open-source API layer for the MongoDB you already run. Docs: [mongorpc.github.io/docs/sdks/go](https://mongorpc.github.io/docs/sdks/go/).

Version 2 lives at the module path `github.com/mongorpc/mongorpc-go/v2`.

## Installation

```bash
go get github.com/mongorpc/mongorpc-go/v2/mongorpc
```

## Quick Start

```go
package main

import (
    "context"
    "log"
    
    "github.com/mongorpc/mongorpc-go/v2/mongorpc"
)

func main() {
    // Connect
    client, err := mongorpc.NewClient("localhost:50051",
        mongorpc.WithAPIKey("your-api-key"),
    )
    if err != nil {
        log.Fatal(err)
    }
    defer client.Close()

    ctx := context.Background()
    users := client.Database("mydb").Collection("users")

    // Insert
    result, err := users.InsertOne(ctx, mongorpc.Document{
        "name": "Alice",
        "age":  30,
    })

    // Find by ID
    doc, err := users.FindByID(ctx, result.InsertedID)

    // Query builder
    docs, err := users.Query().
        Where("active", true).
        Gte("age", 21).
        SortDesc("createdAt").
        Limit(10).
        All(ctx)

    // Update
    _, err = users.UpdateByID(ctx, result.InsertedID, mongorpc.Update{
        "$set": mongorpc.Document{"verified": true},
    })

    // Delete
    _, err = users.DeleteByID(ctx, result.InsertedID)
}
```

## API

### Client

```go
client, err := mongorpc.NewClient(address,
    mongorpc.WithAPIKey(key),
    mongorpc.WithToken(jwt),
    mongorpc.WithTimeout(10*time.Second),
)
```

### Connecting securely

The client uses TLS with the system root CAs for every address except loopback (`localhost`, `127.0.0.1`, `[::1]`) and unix sockets, so API keys and tokens are never sent in plaintext over the network. A local dev server needs no setup.

```go
// Remote server: TLS by default.
client, err := mongorpc.NewClient("api.example.com:443", mongorpc.WithToken(jwt))

// Server with a private or self-signed CA.
client, err := mongorpc.NewClient("mongorpc.internal:50051",
    mongorpc.WithCACertFile("/etc/mongorpc/ca.pem"))

// Plaintext to a non-loopback host, e.g. a dev server on your LAN.
// Credentials travel unencrypted.
client, err := mongorpc.NewClient("192.168.1.20:50051", mongorpc.WithInsecure())
```

| Option | Effect |
|--------|--------|
| `WithTLS()` | Force TLS, even on loopback |
| `WithCACert(pem)` / `WithCACertFile(path)` | Trust a private CA instead of the system roots |
| `WithServerName(name)` | Check the certificate against `name` (when dialling by IP) |
| `WithTLSConfig(cfg)` | Use your own `*tls.Config` (client certificates, etc.) |
| `WithInsecure()` | Plaintext to any host |

`NewAdminClient(address, key, secret, opts...)` takes the same options.

### Collection Methods

| Method | Description |
|--------|-------------|
| `FindByID(ctx, id)` | Find by ID |
| `FindOne(ctx, filter)` | Find single document |
| `Find(ctx, filter, opts)` | Find documents |
| `InsertOne(ctx, doc)` | Insert document |
| `InsertMany(ctx, docs)` | Insert multiple |
| `UpdateByID(ctx, id, update)` | Update by ID |
| `UpdateOne/Many(ctx, filter, update)` | Update |
| `DeleteByID(ctx, id)` | Delete by ID |
| `DeleteOne/Many(ctx, filter)` | Delete |
| `CountDocuments(ctx, filter)` | Count |
| `Aggregate(ctx, pipeline)` | Aggregation |
| `Query()` | Fluent query builder |

Every write takes optional `mongorpc.WithIdempotencyKey(key)`. With a key, the server applies the write at most once and returns the first result to retries, so `$inc` and `$push` are safe to retry. Use a new random key per logical write and resend the same key on retry:

```go
key := uuid.NewString()
res, err := counters.UpdateByID(ctx, id, mongorpc.Update{"$inc": map[string]any{"n": 1}}, mongorpc.WithIdempotencyKey(key))
```

### Query Builder

```go
users.Query().
    Where("field", value).
    Eq("field", value).
    Gt("field", value).
    In("field", values...).
    Regex("field", "pattern").
    Select("field1", "field2").
    SortAsc("field").
    SortDesc("field").
    Limit(10).
    Skip(20).
    All(ctx)
```

## Real-time updates

`Watch` reconnects on its own after network failures and resumes where it
left off. Keep the last resume token to continue after a restart.
`OnResumeToken` reports a token only once you have received the next item,
so a saved token never skips a change you had not finished handling (the
last change may be delivered again after a restart, so apply changes
idempotently):

```go
ch, err := coll.Watch(ctx, nil, mongorpc.ChangeStreamOptions{
    ResumeAfter:   savedToken,                         // optional
    OnResumeToken: func(t []byte) { savedToken = t },  // persist durably
    OnError:       func(err error) { log.Println(err) },
})
if err != nil {
    return err
}
for ev := range ch {
    if ev.OperationType == "resync" {
        reloadEverything() // offline longer than the oplog window
        continue
    }
    fmt.Println(ev.OperationType, ev.DocumentKey["_id"], ev.FullDocument)
}
```

A resumed stream can repeat the last change, so apply changes idempotently.

## Examples

Runnable examples: [mongorpc/examples/go](https://github.com/mongorpc/examples/tree/master/go).

## License

Apache-2.0
