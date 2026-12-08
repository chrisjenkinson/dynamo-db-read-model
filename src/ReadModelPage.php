<?php

declare(strict_types=1);

namespace chrisjenkinson\DynamoDbReadModel;

use Broadway\ReadModel\Identifiable;

final class ReadModelPage
{
    /**
     * @param list<Identifiable> $items
     */
    public function __construct(
        public readonly array $items,
        public readonly ?string $next
    ) {
    }
}
