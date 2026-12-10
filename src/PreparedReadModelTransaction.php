<?php

declare(strict_types=1);

namespace chrisjenkinson\DynamoDbReadModel;

use AsyncAws\DynamoDb\ValueObject\TransactWriteItem;
use Closure;

final class PreparedReadModelTransaction
{
    /**
     * @internal Created by DeferredDynamoDbRepository::prepareTransaction().
     *
     * @param list<TransactWriteItem> $actions
     * @param Closure(bool): void    $finish
     */
    public function __construct(
        private readonly array $actions,
        private ?Closure $finish
    ) {
    }

    public function __destruct()
    {
        $this->finish(false);
    }

    private function __clone()
    {
    }

    /**
     * @return list<TransactWriteItem>
     */
    public function actions(): array
    {
        return $this->actions;
    }

    public function confirmCommitted(): void
    {
        $this->finish(true);
    }

    private function finish(bool $committed): void
    {
        $finish       = $this->finish;
        $this->finish = null;

        if (null !== $finish) {
            $finish($committed);
        }
    }
}
