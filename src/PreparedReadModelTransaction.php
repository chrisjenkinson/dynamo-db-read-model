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
     * @param Closure(): void        $confirm
     */
    public function __construct(
        private readonly array $actions,
        private ?Closure $confirm
    ) {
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
        $confirm       = $this->confirm;
        $this->confirm = null;

        if (null !== $confirm) {
            $confirm();
        }
    }
}
