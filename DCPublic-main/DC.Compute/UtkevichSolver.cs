using System.Buffers.Text;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Security.Cryptography;
using System.Text;

namespace DC.Compute;

public sealed class UtkevichSolver : IPowSolver
{
    public const int TaskCount = 100;
    public const int MaximumDifficultyBits = 24;
    public const int MaximumWorkers = TaskCount;

    public async Task<PowResult> SolveAsync(string seed, int difficultyBits, int workerCount,
        IProgress<PowProgress>? progress, CancellationToken cancellationToken,
        PowTelemetry? telemetry = null)
    {
        if (seed is null || seed.Length != 6 || seed.Any(c => c is < '0' or > '9'))
            throw new ArgumentException("The seed must contain exactly six decimal digits.", nameof(seed));
        if (difficultyBits is < 1 or > MaximumDifficultyBits)
            throw new ArgumentOutOfRangeException(nameof(difficultyBits));
        if (workerCount is < 1 or > MaximumWorkers)
            throw new ArgumentOutOfRangeException(nameof(workerCount));

        var solutions = new PowSolution[TaskCount];
        int completed = 0;
        long totalAttempts = 0;

        // Динамическая очередь задач для равномерной загрузки воркеров
        var taskQueue = new ConcurrentQueue<int>(Enumerable.Range(0, TaskCount));

        var elapsed = Stopwatch.StartNew();
        telemetry?.Start();

        try
        {
            var tasks = new Task[workerCount];

            for (int i = 0; i < workerCount; i++)
            {
                int lane = i; // Фиксированный номер полосы для телеметрии
                tasks[i] = Task.Factory.StartNew(() =>
                {
                    // Воркер берет задачи из очереди, пока они не закончатся
                    while (taskQueue.TryDequeue(out int taskId))
                    {
                        cancellationToken.ThrowIfCancellationRequested();

                        int currentLane = telemetry?.BeginWork(taskId, lane) ?? -1;
                        try
                        {
                            progress?.Report(new PowProgress(taskId, null,
                                Volatile.Read(ref completed), Interlocked.Read(ref totalAttempts)));

                            var (nonce, attempts) = SolveChallenge(seed, taskId, difficultyBits, cancellationToken, telemetry, currentLane);

                            cancellationToken.ThrowIfCancellationRequested();

                            var solution = new PowSolution(taskId, nonce);
                            solutions[taskId] = solution;

                            telemetry?.Solved(taskId);
                            long recordedAttempts = Interlocked.Add(ref totalAttempts, attempts);
                            int recordedCompleted = Interlocked.Increment(ref completed);

                            progress?.Report(new PowProgress(taskId, solution, recordedCompleted, recordedAttempts));
                        }
                        finally
                        {
                            telemetry?.EndWork(currentLane);
                        }
                    }
                }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
            }

            await Task.WhenAll(tasks);
            elapsed.Stop();
            cancellationToken.ThrowIfCancellationRequested();

            return new PowResult(Array.AsReadOnly(solutions), elapsed.Elapsed, completed, workerCount, totalAttempts);
        }
        finally
        {
            telemetry?.Finish();
        }
    }

    private static (ulong Nonce, long Attempts) SolveChallenge(string seed, int taskId,
        int difficultyBits, CancellationToken cancellationToken, PowTelemetry? telemetry, int lane)
    {
        // ВНИМАНИЕ: Убраны пробелы вокруг разделителей, как требует задание!
        byte[] prefix = Encoding.UTF8.GetBytes($"BSU-POW-1|{seed}|{taskId}|");
        Span<byte> message = stackalloc byte[prefix.Length + 20];
        prefix.AsSpan().CopyTo(message);
        Span<byte> hash = stackalloc byte[32];

        long attempts = 0;
        long reported = 0;

        try
        {
            for (ulong nonce = 0; nonce < ulong.MaxValue; nonce++)
            {
                // Проверка отмены раз в 512 итераций (оптимально для производительности)
                if ((nonce & 511UL) == 0) cancellationToken.ThrowIfCancellationRequested();

                if (!Utf8Formatter.TryFormat(nonce, message[prefix.Length..], out int digits))
                    throw new InvalidOperationException("Could not encode the nonce.");

                SHA256.HashData(message[..(prefix.Length + digits)], hash);
                attempts++;

                // Отправляем телеметрию пачками, чтобы не тормозить вычисления
                if (telemetry is not null && (attempts & 8191) == 0)
                {
                    telemetry.AddAttempts(lane, taskId, attempts - reported);
                    reported = attempts;
                }

                if (HasLeadingZeroBits(hash, difficultyBits))
                    return (nonce, attempts);
            }
            throw new InvalidOperationException($"Task {taskId} exhausted all nonces.");
        }
        finally
        {
            telemetry?.AddAttempts(lane, taskId, attempts - reported);
        }
    }

    private static bool HasLeadingZeroBits(ReadOnlySpan<byte> hash, int difficultyBits)
    {
        int completeBytes = difficultyBits / 8;
        for (int index = 0; index < completeBytes; index++)
            if (hash[index] != 0) return false;

        int remainingBits = difficultyBits % 8;
        return remainingBits == 0 || (hash[completeBytes] >> (8 - remainingBits)) == 0;
    }
}
