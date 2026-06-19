//
// PRESENTATION / API
//
namespace Acme.Booking.Api
{
    using Acme.Booking.Application.Commands;
    using Acme.Booking.Application.UseCases;    
    using Confluent.Kafka;
    using System.Text.Json;

    public class BookingProcessor
        : BackgroundService
    {
        private readonly ILogger<BookingProcessor> _logger;
        private readonly IServiceScopeFactory _scopeFactory;

        private readonly IConsumer<Ignore, string> _consumer;
        private readonly string _consumerTopic;

        public BookingProcessor
        (
            IServiceScopeFactory scopeFactory,
            IConfiguration configuration,
            ILogger<BookingProcessor> logger
        )
        {
            _logger = logger;
            _scopeFactory = scopeFactory;

            var consumerConfig = new ConsumerConfig
            {
                BootstrapServers = configuration["Kafka:BootstrapServers"],
                GroupId = configuration["Kafka:ConsumerGroupId"],
                AutoOffsetReset = AutoOffsetReset.Latest,
                EnableAutoCommit = false,
                EnableAutoOffsetStore = false
            };

            _consumerTopic = configuration["Kafka:Topic"]!;
            _consumer = new ConsumerBuilder<Ignore, string>(consumerConfig)
                .Build();
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            if (_logger.IsEnabled(LogLevel.Information))
            {
                _logger.LogInformation($"Booking processor started at: {DateTimeOffset.Now}");
            }

            try
            {
                _consumer.Subscribe(_consumerTopic);
            }
            catch(Exception ex)
            {
                _logger.LogError("Unable to subscribe to topic: {Topic}", _consumerTopic);
                throw;
            }

            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    var consumeResult = _consumer.Consume(TimeSpan.FromMilliseconds(100));

                    if (consumeResult != null)
                    {
                        var message = consumeResult.Message?.Value;

                        _consumer.StoreOffset(consumeResult);
                        _consumer.Commit(consumeResult);

                        if (string.IsNullOrEmpty(message)) 
                        {
                            _logger.LogError("null-body message received from topic: {Topic}", _consumerTopic);
                            continue;
                        }

                        var bookingCommand = JsonSerializer
                            .Deserialize<CreateBookingCommand>(message);

                        var bookingUseCase = _scopeFactory
                            .CreateScope()
                            .ServiceProvider
                            .GetRequiredService<ICreateBookingUseCase>();

                        var bookingResult = await bookingUseCase.BookAsync
                        (
                            bookingCommand!.RoomId, 
                            bookingCommand!.CustomerId, 
                            new Domain.ValueObjects.BookingPeriod(bookingCommand.From, bookingCommand.To)
                        );

                        if (!bookingResult.IsSuccess)
                        {
                            _logger.LogWarning("Unable to process booking command (correlationd: {CorrelationId}): {ErrorMessage}",
                                bookingCommand.CorrelationId, bookingResult.Error);
                        }
                    }
                }
                catch (OperationCanceledException)
                {
                    if (_logger.IsEnabled(LogLevel.Debug))
                    {
                        _logger.LogDebug("Unable to complete process booking command from topic: {Topic}. Operation was cancelled", _consumerTopic);
                    }
                }
                catch(ConsumeException cex)
                {
                    _logger.LogError(cex, "Unable to process booking command from topic: {Topic}", _consumerTopic);
                }
            }
        }

        public override Task StopAsync(CancellationToken cancellationToken)
        {
            _logger.LogInformation($"Booking processor stopping at: {DateTimeOffset.Now}");

            return base.StopAsync(cancellationToken);
        }
    }
}

// ------------------------------------------------------------
// APPLICATION
// ------------------------------------------------------------
#region APPLICATION LAYER

namespace Acme.Booking.Application
{
    using Acme.Booking.Domain.Entities;
    using Acme.Booking.Domain.ValueObjects;
    using System.Text.Json.Serialization;

    namespace Commands
    {
        public sealed class CreateBookingCommand
        {
            [JsonPropertyName("correlation_id")]
            public required Guid CorrelationId { get; set; }

            [JsonPropertyName("customer_id")]
            public required Guid CustomerId { get; set; }

            [JsonPropertyName("room_id")]
            public required Guid RoomId { get; set; }

            [JsonPropertyName("period_from")]
            public required DateTimeOffset From { get; set; }

            [JsonPropertyName("period_from")]
            public required DateTimeOffset To { get; set; }
        }
    }

    namespace UseCases
    {
        public interface ICreateBookingUseCase
        {
            Task<Result<BookingReservation?>> BookAsync(Guid roomId, Guid customerId, BookingPeriod period);
        }
    }

    namespace Services
    {
        public interface IReservationService
        {
            Task<bool> TryReserveAsync(Guid roomId, BookingPeriod bookingPeriod, out Guid? reservationId, CancellationToken cancellationToken = default);
        }
    }

    namespace Repositories
    {
        public interface IBookingRepository
        {
            Task<Booking> GetAsync(Guid bookingId, CancellationToken cancellationToken = default);
        }
    }

    public class Result<T>
    {
        public bool IsSuccess { get; private set; }
        public T? Value { get; private set; }
        public string Error { get; private set; }

        public Result(T value)
        {
            IsSuccess = true;
            Value = value!;
        }

        public Result(string error)
        {
            IsSuccess = false;
            Error = error;
        }
    }
}
#endregion

// ------------------------------------------------------------
// DOMAIN
// ------------------------------------------------------------
#region DOMAIN LAYER

namespace Acme.Booking.Domain
{
    namespace Entities
    {
        using Acme.Booking.Application.Services;
        using Acme.Booking.Domain.ValueObjects;

        public class Booking(IReservationService reservationService)
        {
            public Guid Id { get; private set; }

            public BookingReservation Create(Guid roomId, Guid customerId, BookingPeriod period) 
            {
                var result = reservationService
                    .TryReserveAsync(roomId, period, out var reservationId)
                    .ConfigureAwait(false)
                    .GetAwaiter()
                    .GetResult();

                if (!result)
                {
                    throw new ApplicationException("Unable to create booking reservation");
                }

                return new BookingReservation(reservationId.Value, roomId, DateTime.Now.AddMinutes(15));
            }
        }
    }

    namespace ValueObjects
    {
        public record struct BookingPeriod
        {
            public BookingPeriod(DateTimeOffset from, DateTimeOffset to)
            {
                From = from;
                To = to;
            }

            public DateTimeOffset From { get; private set; }
            public DateTimeOffset To { get; private set; }
        }

        public record BookingReservation
        {
            public BookingReservation(Guid reservationId, Guid roomId, DateTime dateTime)
            {
                Token = reservationId;
                RoomId = roomId;
                ValidUntil = dateTime;
            }

            public Guid Token { get; private set; }
            public Guid RoomId { get; private set; }
            public DateTimeOffset ValidUntil { get; private set; }
        }

        public enum BookingStatus
        {
            Pending,
            Confirmed,
            Completed,
            Canceled
        }
    }

    namespace Events
    {
        public interface IDomainEvent { }
        public sealed class BookingCreatedEvent 
            : IDomainEvent { }
    }
}

#endregion

// ------------------------------------------------------------
// INFRASRUCTURE
// ------------------------------------------------------------
#region INFRASTRUCTURE LAYER

namespace Acme.Booking.Infra.UseCases
{
    using Acme.Booking.Application;
    using Acme.Booking.Application.Services;
    using Acme.Booking.Domain.Entities;
    using Acme.Booking.Domain.ValueObjects;

    public sealed class BookingUseCase 
        : Application.UseCases.ICreateBookingUseCase
    {
        private readonly IReservationService _reservationService;
        private readonly ILogger<BookingUseCase> _logger;

        public BookingUseCase(IReservationService reservationService, ILogger<BookingUseCase> logger)
        {
            _reservationService = reservationService;
            _logger = logger;
        }

        public Task<Result<BookingReservation?>> BookAsync(Guid roomId, Guid customerId, BookingPeriod period)
        {
            var booking = new Booking(_reservationService);
            var bookingReservation = booking.Create(roomId, customerId, period);

            _logger.LogInformation("Created booking reservation {ReservationId} for customer {CustomerId}", bookingReservation.Token, customerId);

            return Task.FromResult(new Result<BookingReservation?>(bookingReservation));
        }
    }
}

#endregion

// MISC

public async Task ProcessStreamAsync(Stream networkStream)
{
    byte[] buffer = ArrayPool<byte>.Shared.Rent(100 * 1024);    

    int bytesRead = await networkStream.ReadAsync(buffer, 0, buffer.Length);
    if (bytesRead == 0) 
    {
        return;
    }
    
    var span = new Span<byte>(buffer, 0, bytesRead);
    ProcessChunk(span);
}

