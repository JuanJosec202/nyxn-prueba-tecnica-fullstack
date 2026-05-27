using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using Microsoft.Extensions.Logging;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;

namespace Nyxn.PruebaTecnica.Backend;

public sealed class DataOrchestrationService
{
    private readonly ILogger<DataOrchestrationService> logger;
    private readonly IOperationsRepository operationsRepository;
    private readonly IExternalRestClient restClient;
    private readonly IExternalSoapClient soapClient;

    public DataOrchestrationService(
        ILogger<DataOrchestrationService> logger,
        IOperationsRepository operationsRepository,
        IExternalRestClient restClient,
        IExternalSoapClient soapClient)
    {
        this.logger = logger;
        this.operationsRepository = operationsRepository;
        this.restClient = restClient;
        this.soapClient = soapClient;
    }

    public async Task<BatchDispatchResult> ProcessPendingOperationsAsync(
        int batchSize,
        int maxDegreeOfParallelism,
        CancellationToken cancellationToken)
    {
        if (batchSize <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(batchSize));
        }

        if (maxDegreeOfParallelism <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(maxDegreeOfParallelism));
        }

        IReadOnlyCollection<OperationRecord> operations =
            await operationsRepository.GetPendingOperationsAsync(batchSize, cancellationToken);

        if (operations.Count == 0)
        {
            return BatchDispatchResult.Empty;
        }

        var processedOperationIds = new ConcurrentBag<Guid>();
        var failures = new ConcurrentBag<OperationFailure>();

        var parallelOptions = new ParallelOptions
        {
            MaxDegreeOfParallelism = maxDegreeOfParallelism,
            CancellationToken = cancellationToken
        };

        await Parallel.ForEachAsync(operations, parallelOptions, async (operation, token) =>
        {
            try
            {
                await DispatchOperationAsync(operation, token);
                processedOperationIds.Add(operation.OperationId);
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            catch (Exception ex)
            {
                logger.LogError(
                    ex,
                    "Error dispatching operation {OperationId} to {TargetSystem}",
                    operation.OperationId,
                    operation.TargetSystem);

                failures.Add(new OperationFailure(operation.OperationId, ex.Message));
            }
        });

        if (processedOperationIds.Count > 0)
        {
            await operationsRepository.MarkAsProcessedAsync(processedOperationIds.ToArray(), cancellationToken);
        }

        if (failures.Count > 0)
        {
            await operationsRepository.MarkAsFailedAsync(failures.ToArray(), cancellationToken);
        }

        return new BatchDispatchResult(
            operations.Count,
            processedOperationIds.Count,
            failures.Count,
            failures.ToArray());
    }

    private Task DispatchOperationAsync(OperationRecord operation, CancellationToken cancellationToken)
    {
        return operation.TargetSystem switch
        {
            TargetSystem.Rest => restClient.SendAsync(operation, cancellationToken),
            TargetSystem.Soap => soapClient.SendAsync(operation, cancellationToken),
            _ => throw new NotSupportedException($"Target system '{operation.TargetSystem}' is not supported.")
        };
    }
}

public sealed class OAuthDelegatingHandler : DelegatingHandler
{
    private readonly ITokenProvider tokenProvider;

    public OAuthDelegatingHandler(ITokenProvider tokenProvider)
    {
        this.tokenProvider = tokenProvider;
    }

    protected override async Task<HttpResponseMessage> SendAsync(
        HttpRequestMessage request,
        CancellationToken cancellationToken)
    {
        HttpRequestMessage retryRequest = await CloneRequestAsync(request, cancellationToken);

        AccessToken token = await tokenProvider.GetAccessTokenAsync(cancellationToken);
        request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token.Value);

        HttpResponseMessage response = await base.SendAsync(request, cancellationToken);

        if (response.StatusCode != System.Net.HttpStatusCode.Unauthorized)
        {
            return response;
        }

        response.Dispose();

        AccessToken refreshedToken = await tokenProvider.RefreshAccessTokenAsync(
            cancellationToken,
            forceRefresh: true);
        retryRequest.Headers.Authorization = new AuthenticationHeaderValue("Bearer", refreshedToken.Value);

        return await base.SendAsync(retryRequest, cancellationToken);
    }

    private static async Task<HttpRequestMessage> CloneRequestAsync(
        HttpRequestMessage request,
        CancellationToken cancellationToken)
    {
        var clone = new HttpRequestMessage(request.Method, request.RequestUri);

        foreach (var header in request.Headers)
        {
            clone.Headers.TryAddWithoutValidation(header.Key, header.Value);
        }

        if (request.Content is not null)
        {
            byte[] body = await request.Content.ReadAsByteArrayAsync(cancellationToken);
            clone.Content = new ByteArrayContent(body);

            foreach (var header in request.Content.Headers)
            {
                clone.Content.Headers.TryAddWithoutValidation(header.Key, header.Value);
            }
        }

        return clone;
    }
}

public sealed class OAuthTokenProvider : ITokenProvider
{
    private readonly HttpClient httpClient;
    // Prevents a token refresh stampede when many requests detect expiration at once.
    private readonly SemaphoreSlim refreshLock = new(1, 1);
    private AccessToken? cachedToken;

    public OAuthTokenProvider(HttpClient httpClient)
    {
        this.httpClient = httpClient;
    }

    public async Task<AccessToken> GetAccessTokenAsync(CancellationToken cancellationToken)
    {
        if (cachedToken is not null && !cachedToken.IsExpiredSoon())
        {
            return cachedToken;
        }

        return await RefreshAccessTokenAsync(cancellationToken);
    }

    public async Task<AccessToken> RefreshAccessTokenAsync(
        CancellationToken cancellationToken,
        bool forceRefresh = false)
    {
        await refreshLock.WaitAsync(cancellationToken);

        try
        {
            if (!forceRefresh && cachedToken is not null && !cachedToken.IsExpiredSoon())
            {
                return cachedToken;
            }

            var request = new HttpRequestMessage(HttpMethod.Post, "oauth/token")
            {
                Content = JsonContent.Create(new
                {
                    grant_type = cachedToken?.RefreshToken is null ? "client_credentials" : "refresh_token",
                    refresh_token = cachedToken?.RefreshToken
                })
            };

            using HttpResponseMessage response = await httpClient.SendAsync(request, cancellationToken);
            response.EnsureSuccessStatusCode();

            TokenResponse payload =
                await response.Content.ReadFromJsonAsync<TokenResponse>(cancellationToken: cancellationToken)
                ?? throw new InvalidOperationException("OAuth token response was empty.");

            cachedToken = new AccessToken(
                payload.AccessToken,
                payload.RefreshToken,
                DateTimeOffset.UtcNow.AddSeconds(payload.ExpiresIn));

            return cachedToken;
        }
        finally
        {
            refreshLock.Release();
        }
    }
}

public interface IOperationsRepository
{
    Task<IReadOnlyCollection<OperationRecord>> GetPendingOperationsAsync(
        int batchSize,
        CancellationToken cancellationToken);

    Task MarkAsProcessedAsync(Guid[] operationIds, CancellationToken cancellationToken);

    Task MarkAsFailedAsync(OperationFailure[] failures, CancellationToken cancellationToken);
}

public interface IExternalRestClient
{
    Task SendAsync(OperationRecord operation, CancellationToken cancellationToken);
}

public interface IExternalSoapClient
{
    Task SendAsync(OperationRecord operation, CancellationToken cancellationToken);
}

public interface ITokenProvider
{
    Task<AccessToken> GetAccessTokenAsync(CancellationToken cancellationToken);

    Task<AccessToken> RefreshAccessTokenAsync(
        CancellationToken cancellationToken,
        bool forceRefresh = false);
}

public sealed record OperationRecord(
    Guid OperationId,
    string ExternalReference,
    decimal Amount,
    string CurrencyCode,
    TargetSystem TargetSystem,
    string Payload);

public sealed record OperationFailure(Guid OperationId, string ErrorMessage);

public sealed record BatchDispatchResult(
    int TotalFetched,
    int Processed,
    int Failed,
    IReadOnlyCollection<OperationFailure> Failures)
{
    public static BatchDispatchResult Empty { get; } =
        new(0, 0, 0, Array.Empty<OperationFailure>());
}

public sealed record AccessToken(string Value, string? RefreshToken, DateTimeOffset ExpiresAtUtc)
{
    public bool IsExpiredSoon() => ExpiresAtUtc <= DateTimeOffset.UtcNow.AddMinutes(1);
}

public sealed record TokenResponse(
    [property: JsonPropertyName("access_token")] string AccessToken,
    [property: JsonPropertyName("refresh_token")] string? RefreshToken,
    [property: JsonPropertyName("expires_in")] int ExpiresIn);

public enum TargetSystem
{
    Rest = 1,
    Soap = 2
}

/*
    Registro sugerido en Program.cs:

    services.AddHttpClient<ITokenProvider, OAuthTokenProvider>(client =>
    {
        client.BaseAddress = new Uri("https://auth....");
    });

    services.AddTransient<OAuthDelegatingHandler>();

    services.AddHttpClient<IExternalRestClient, ExternalRestClient>(client =>
    {
        client.BaseAddress = new Uri("https://api....");
        client.Timeout = TimeSpan.FromSeconds(30);
    })
    .AddHttpMessageHandler<OAuthDelegatingHandler>();

    Para SOAP en .NET Core:
    - generar cliente con dotnet-svcutil o Connected Services
    - usar contratos asincronos
    - configurar cuotas y timeouts segun el payload esperado


    En produccion, el envio a sistemas externos debe ser idempotente
    usando ExternalReference o un Idempotency-Key, para evitar duplicados
    si la operacion se envia correctamente pero falla el marcado como
    procesada en base de datos
*/
