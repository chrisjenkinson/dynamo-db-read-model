<?php

declare(strict_types=1);

namespace chrisjenkinson\DynamoDbReadModel;

use Closure;

final class ReadModelSnapshotStore
{
    /**
     * @var array<string, ReadModelSnapshot>
     */
    private array $snapshots = [];

    /**
     * @var array<string, positive-int>
     */
    private array $openTransactions = [];

    public function hasSameSnapshot(ReadModelSnapshot $snapshot): bool
    {
        $key = $snapshot->key();
        if (isset($this->openTransactions[$key])) {
            return false;
        }

        $remembered = $this->snapshots[$key] ?? null;

        return $remembered instanceof ReadModelSnapshot
            && $remembered->matches($snapshot->serializedData);
    }

    public function remember(ReadModelSnapshot $snapshot): void
    {
        $this->snapshots[$snapshot->key()] = $snapshot;
    }

    public function forget(string $table, string $name, string $class, string $id): void
    {
        unset($this->snapshots[ReadModelSnapshot::keyFor($table, $name, $class, $id)]);
    }

    /**
     * @internal
     *
     * @param list<string> $ids
     *
     * @return Closure(): void
     */
    public function suspendWriteSuppression(string $table, string $name, string $class, array $ids): Closure
    {
        $keys = [];
        foreach ($ids as $id) {
            $keys[] = ReadModelSnapshot::keyFor($table, $name, $class, $id);
        }

        foreach ($keys as $key) {
            $this->openTransactions[$key] = ($this->openTransactions[$key] ?? 0) + 1;
        }

        return function () use ($keys): void {
            foreach ($keys as $key) {
                if (1 === $this->openTransactions[$key]) {
                    unset($this->openTransactions[$key], $this->snapshots[$key]);
                } else {
                    --$this->openTransactions[$key];
                }
            }
        };
    }

    public function clear(): void
    {
        $this->snapshots = [];
    }
}
