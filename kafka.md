# Itmo.Dev.Platform.Kafka — Руководство

## Обзор

`Itmo.Dev.Platform.Kafka` — обёртка над `Confluent.Kafka`, которая упрощает работу с Apache Kafka в .NET приложениях.

### Ключевые особенности:
- **Автоматический BackgroundService** — не нужно создавать свой `IHostedService`
- **Protobuf/JSON сериализация** — из коробки
- **Inbox/Outbox паттерны** — для гарантированной доставки
- **Батчинг и параллелизм** — настраиваемая обработка

---

## Важно

> **BackgroundService создавать НЕ НУЖНО!**  
> Библиотека автоматически регистрирует `IHostedService` для всех консьюмеров при вызове `AddPlatformKafka()`.

---

## Установка

### 1. Добавить версии пакетов в `Directory.Packages.props`:

```xml
<PackageVersion Include="Itmo.Dev.Platform.Kafka" Version="1.6.10" />
```

### 2. Добавить ссылки в `Kafka.csproj`:

```xml
<ItemGroup>
    <PackageReference Include="Itmo.Dev.Platform.Kafka" />
    <PackageReference Include="Google.Protobuf" />
    <PackageReference Include="Grpc.Tools">
        <PrivateAssets>all</PrivateAssets>
        <IncludeAssets>runtime; build; native; contentfiles; analyzers</IncludeAssets>
    </PackageReference>
</ItemGroup>

<!-- Proto файлы для сообщений -->
<ItemGroup>
    <Protobuf Include="protos\**\*.proto" GrpcServices="None" />
</ItemGroup>
```

---

## Consumer (Получение сообщений)

### Что такое Consumer?

Consumer — это обработчик входящих сообщений из Kafka топика. Библиотека автоматически:
- Подписывается на топик
- Читает сообщения в фоновом режиме
- Вызывает ваш обработчик
- Управляет offset commit

### Direct Consumer (простой)

Используйте когда:
- Потеря сообщения не критична
- Нет необходимости в повторной обработке

```csharp
using Itmo.Dev.Platform.Kafka.Consumer;

public class MyHandler : IKafkaConsumerHandler<KeyType, ValueType>
{
    private readonly IMyService _service;

    public MyHandler(IMyService service)
    {
        _service = service;
    }

    public async ValueTask HandleAsync(
        IEnumerable<IKafkaConsumerMessage<KeyType, ValueType>> messages,
        CancellationToken ct)
    {
        foreach (var msg in messages)
        {
            // Доступные свойства сообщения:
            // msg.Key       - ключ (для партиционирования)
            // msg.Value     - значение (payload)
            // msg.Timestamp - время отправки (DateTimeOffset)
            // msg.Topic     - имя топика
            // msg.Partition - номер партиции
            // msg.Offset    - смещение в партиции

            await _service.ProcessAsync(msg.Value, ct);
        }
    }
}
```

### Inbox Consumer (с гарантией)

Используйте когда:
- Критически важно не потерять сообщение
- Нужна возможность повторной обработки
- Требуется идемпотентность

```csharp
using Itmo.Dev.Platform.Kafka.Consumer;
using Itmo.Dev.Platform.MessagePersistence;

public class MyInboxHandler : IKafkaInboxHandler<KeyType, ValueType>
{
    public async ValueTask HandleAsync(
        IEnumerable<IKafkaInboxMessage<KeyType, ValueType>> messages,
        CancellationToken ct)
    {
        foreach (var msg in messages)
        {
            try
            {
                await ProcessAsync(msg.Value, ct);
                // Результат по умолчанию: Success (сообщение обработано)
            }
            catch (TemporaryException)
            {
                // Ignored = будет повторено позже
                msg.SetResult(MessageHandleResult.Ignored);
            }
            catch (PermanentException)
            {
                // Failure = не будет повторяться
                msg.SetResult(MessageHandleResult.Failure);
            }
        }
    }
}
```

**Результаты обработки:**
| Результат | Описание |
|-----------|----------|
| `Success` | Сообщение успешно обработано, больше не повторяется |
| `Failure` | Ошибка обработки, больше не повторяется |
| `Ignored` | Не обработано, будет повторено при следующем запуске inbox |

---

## Producer (Отправка сообщений)

### Что такое Producer?

Producer отправляет сообщения в Kafka топик. Получаете его из DI и вызываете `ProduceAsync()`.

### Базовый пример

```csharp
using Itmo.Dev.Platform.Kafka.Extensions;
using Itmo.Dev.Platform.Kafka.Producer;

public class MyEventPublisher
{
    // Инжектится из DI автоматически после регистрации
    private readonly IKafkaMessageProducer<KeyType, ValueType> _producer;

    public MyEventPublisher(IKafkaMessageProducer<KeyType, ValueType> producer)
    {
        _producer = producer;
    }

    public async Task PublishAsync(long entityId, string data, CancellationToken ct)
    {
        // 1. Создаём ключ (используется для партиционирования)
        var key = new KeyType { EntityId = entityId };

        // 2. Создаём значение (payload сообщения)
        var value = new ValueType 
        { 
            Data = data,
            Timestamp = Timestamp.FromDateTime(DateTime.UtcNow)
        };

        // 3. Создаём сообщение
        var message = new KafkaProducerMessage<KeyType, ValueType>(key, value);

        // 4. Отправляем
        await _producer.ProduceAsync(message, ct);
    }
}
```

### Outbox Producer (с гарантией доставки)

Для критичных сообщений можно использовать Outbox паттерн — сообщение сначала сохраняется в БД, затем отправляется в Kafka.

Регистрация отличается только добавлением `.WithOutbox()` (см. раздел Регистрация).

---

## Регистрация в DI

### ServiceCollectionExtensions.cs

```csharp
using Itmo.Dev.Platform.Kafka.Extensions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

public static class ServiceCollectionExtensions
{
    public static IServiceCollection AddKafka(
        this IServiceCollection services,
        IConfiguration configuration)
    {
        // Секции конфигурации
        const string consumerKey = "Kafka:Consumers";
        const string producerKey = "Kafka:Producers";

        services.AddPlatformKafka(kafka => kafka
            // Общие настройки (host, security)
            .ConfigureOptions(configuration.GetSection("Kafka"))

            // === CONSUMERS ===
            
            // Direct consumer
            .AddConsumer(consumer => consumer
                .WithKey<EventKey>()           // Тип ключа (из proto)
                .WithValue<EventValue>()       // Тип значения (из proto)
                .WithConfiguration(configuration.GetSection($"{consumerKey}:Events"))
                .DeserializeKeyWithProto()     // Десериализация ключа
                .DeserializeValueWithProto()   // Десериализация значения
                .HandleWith<EventHandler>())   // Класс-обработчик

            // Inbox consumer (с гарантией)
            .AddConsumer(consumer => consumer
                .WithKey<OtherKey>()
                .WithValue<OtherValue>()
                .WithConfiguration(configuration.GetSection($"{consumerKey}:Other"))
                .DeserializeKeyWithProto()
                .DeserializeValueWithProto()
                .HandleInboxWith<OtherInboxHandler>())  // <- InboxWith!

            // === PRODUCERS ===

            // Direct producer
            .AddProducer(producer => producer
                .WithKey<OutputKey>()
                .WithValue<OutputValue>()
                .WithConfiguration(configuration.GetSection($"{producerKey}:Output"))
                .SerializeKeyWithProto()       // Сериализация ключа
                .SerializeValueWithProto())    // Сериализация значения

            // Outbox producer (с гарантией)
            .AddProducer(producer => producer
                .WithKey<CriticalKey>()
                .WithValue<CriticalValue>()
                .WithConfiguration(configuration.GetSection($"{producerKey}:Critical"))
                .SerializeKeyWithProto()
                .SerializeValueWithProto()
                .WithOutbox()));               // <- Outbox!

        return services;
    }
}
```

### Вызов в Program.cs

```csharp
builder.Services.AddKafka(builder.Configuration);
```

---

## Конфигурация (appsettings.json)

```json
{
  "Kafka": {
    "Host": "localhost:9092",
    "SecurityProtocol": "Plaintext",

    "Consumers": {
      "Events": {
        "IsDisabled": false,
        "Topic": "events-topic",
        "Group": "my-service",
        "ParallelismDegree": 2,
        "BufferSize": 100,
        "BufferWaitLimit": "00:00:01.500",
        "ReadLatest": false
      }
    },

    "Producers": {
      "Output": {
        "Topic": "output-topic",
        "MessageMaxBytes": 1000000
      }
    }
  }
}
```

### Параметры Consumer

| Параметр | Описание | По умолчанию |
|----------|----------|--------------|
| `IsDisabled` | Отключить consumer (можно менять на лету) | `false` |
| `Topic` | Имя топика Kafka (**обязательно**) | — |
| `Group` | Consumer group name | `""` |
| `InstanceId` | ID инстанса в группе | `""` |
| `ParallelismDegree` | Количество параллельных потоков обработки | `1` |
| `BufferSize` | Размер batch (сколько сообщений за раз) | `1` |
| `BufferWaitLimit` | Макс. время ожидания заполнения batch | обязательно если `BufferSize > 1` |
| `ReadLatest` | `true` = читать с конца топика, `false` = с начала | `false` |

### Параметры Producer

| Параметр | Описание | По умолчанию |
|----------|----------|--------------|
| `Topic` | Имя топика (**обязательно**) | — |
| `MessageMaxBytes` | Максимальный размер сообщения в байтах | `1000000` |

---

## Сериализация

### Protobuf (рекомендуется для production)

```csharp
.DeserializeKeyWithProto()
.DeserializeValueWithProto()
.SerializeKeyWithProto()
.SerializeValueWithProto()
```

### JSON (Newtonsoft)

```csharp
.DeserializeKeyWithNewtonsoft()
.DeserializeValueWithNewtonsoft()
.SerializeKeyWithNewtonsoft()
.SerializeValueWithNewtonsoft()
```

---

## Обработка oneof в сообщениях

Когда proto использует `oneof` для разных типов событий:

```protobuf
message EventValue {
  oneof event {
    EntityCreated created = 1;
    EntityUpdated updated = 2;
    EntityDeleted deleted = 3;
  }
}
```

Обработка в C#:

```csharp
foreach (var msg in messages)
{
    switch (msg.Value.EventCase)
    {
        case EventValue.EventOneofCase.Created:
            await HandleCreated(msg.Value.Created, ct);
            break;

        case EventValue.EventOneofCase.Updated:
            await HandleUpdated(msg.Value.Updated, ct);
            break;

        case EventValue.EventOneofCase.Deleted:
            await HandleDeleted(msg.Value.Deleted, ct);
            break;

        case EventValue.EventOneofCase.None:
            // Событие не установлено
            break;
    }
}
```

---

## Структура проекта

```
src/Kafka/
├── Kafka.csproj
├── IAssemblyMarker.cs              # Маркер для сканирования сборки
├── ConsumerHandlers/
│   └── MyEventConsumerHandler.cs   # Обработчик входящих сообщений
├── Producers/
│   └── MyEventPublisher.cs         # Отправка сообщений
├── Extensions/
│   └── ServiceCollectionExtensions.cs
└── protos/
    └── events.proto                # Protobuf схемы сообщений
```

---

## FAQ

### Нужно ли создавать BackgroundService?

**Нет.** Библиотека автоматически создаёт `IHostedService` для каждого зарегистрированного consumer.

### Как отключить consumer временно?

Установите `"IsDisabled": true` в `appsettings.json`. Consumer реагирует на изменения через `IOptionsMonitor`.

### Как обрабатывать ошибки?

- **Direct consumer**: оберните обработку в try-catch, логируйте ошибки
- **Inbox consumer**: используйте `SetResult()` для управления повторами

---

## Ссылки

- [Consumers](https://github.com/itmo-is-dev/platform/wiki/Kafka:-Consumers)
- [Producers](https://github.com/itmo-is-dev/platform/wiki/Kafka:-Producers)
- [Configuration](https://github.com/itmo-is-dev/platform/wiki/Kafka:-Configuration)
- [Samples](https://github.com/itmo-is-dev/platform/tree/master/samples/Itmo.Dev.Platform.Kafka.Samples)
