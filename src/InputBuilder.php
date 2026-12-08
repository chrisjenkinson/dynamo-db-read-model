<?php

declare(strict_types=1);

namespace chrisjenkinson\DynamoDbReadModel;

use AsyncAws\DynamoDb\Input\BatchGetItemInput;
use AsyncAws\DynamoDb\Input\CreateTableInput;
use AsyncAws\DynamoDb\Input\DeleteItemInput;
use AsyncAws\DynamoDb\Input\DeleteTableInput;
use AsyncAws\DynamoDb\Input\DescribeTableInput;
use AsyncAws\DynamoDb\Input\GetItemInput;
use AsyncAws\DynamoDb\Input\PutItemInput;
use AsyncAws\DynamoDb\Input\QueryInput;
use AsyncAws\DynamoDb\ValueObject\AttributeDefinition;
use AsyncAws\DynamoDb\ValueObject\AttributeValue;
use AsyncAws\DynamoDb\ValueObject\KeysAndAttributes;
use AsyncAws\DynamoDb\ValueObject\KeySchemaElement;
use InvalidArgumentException;

final class InputBuilder
{
    public function buildDescribeTableInput(string $tableName): DescribeTableInput
    {
        return new DescribeTableInput([
            'TableName' => $tableName,
        ]);
    }

    public function buildDeleteTableInput(string $tableName): DeleteTableInput
    {
        return new DeleteTableInput([
            'TableName' => $tableName,
        ]);
    }

    public function buildCreateTableInput(string $tableName): CreateTableInput
    {
        return new CreateTableInput([
            'TableName'            => $tableName,
            'AttributeDefinitions' => [
                new AttributeDefinition([
                    'AttributeName' => 'Name',
                    'AttributeType' => 'S',
                ]),
                new AttributeDefinition([
                    'AttributeName' => 'Id',
                    'AttributeType' => 'S',
                ]),
            ],
            'BillingMode' => 'PAY_PER_REQUEST',
            'KeySchema'   => [
                new KeySchemaElement([
                    'AttributeName' => 'Name',
                    'KeyType'       => 'HASH',
                ]),
                new KeySchemaElement([
                    'AttributeName' => 'Id',
                    'KeyType'       => 'RANGE',
                ]),
            ],
        ]);
    }

    public function buildPutItemInput(string $table, string $name, string $id, string $encodedData): PutItemInput
    {
        return new PutItemInput([
            'TableName' => $table,
            'Item'      => [
                'Name' => new AttributeValue([
                    'S' => $name,
                ]),
                'Id' => new AttributeValue([
                    'S' => $id,
                ]),
                'Data' => new AttributeValue([
                    'S' => $encodedData,
                ]),
            ],
        ]);
    }

    public function buildGetItemInput(string $table, string $name, string $id, bool $consistentRead = false): GetItemInput
    {
        $names = [
            '#Data' => 'Data',
        ];
        if ($consistentRead) {
            $names['#Id'] = 'Id';
        }

        return new GetItemInput([
            'TableName'                => $table,
            'Key'                      => $this->key($name, $id),
            'ProjectionExpression'     => $consistentRead ? '#Id, #Data' : '#Data',
            'ExpressionAttributeNames' => $names,
        ] + ($consistentRead ? [
            'ConsistentRead' => true,
        ] : []));
    }

    /**
     * @param list<string> $ids
     */
    public function buildBatchGetItemInput(string $table, string $name, array $ids): BatchGetItemInput
    {
        return new BatchGetItemInput([
            'RequestItems' => [
                $table => new KeysAndAttributes([
                    'Keys' => array_map(static fn (string $id): array => [
                        'Name' => new AttributeValue([
                            'S' => $name,
                        ]),
                        'Id' => new AttributeValue([
                            'S' => $id,
                        ]),
                    ], $ids),
                    'ProjectionExpression'     => '#Id, #Data',
                    'ExpressionAttributeNames' => [
                        '#Id'   => 'Id',
                        '#Data' => 'Data',
                    ],
                ]),
            ],
        ]);
    }

    public function buildBatchGetItemRetryInput(string $table, KeysAndAttributes $keysAndAttributes): BatchGetItemInput
    {
        return new BatchGetItemInput([
            'RequestItems' => [
                $table => $keysAndAttributes,
            ],
        ]);
    }

    public function buildQueryInput(string $table, string $name): QueryInput
    {
        return new QueryInput([
            'TableName'                => $table,
            'KeyConditionExpression'   => '#Name = :name',
            'ExpressionAttributeNames' => [
                '#Name' => 'Name',
            ],
            'ExpressionAttributeValues' => [
                ':name' => new AttributeValue([
                    'S' => $name,
                ]),
            ],
        ]);
    }

    public function buildPageQueryInput(string $table, string $name, ?string $after, int $limit, bool $consistentRead): QueryInput
    {
        if ($limit < 1) {
            throw new InvalidArgumentException('A read-model page requires a positive limit.');
        }

        $input = $this->buildQueryInput($table, $name);
        $input->setLimit($limit);
        $input->setProjectionExpression('#Id, #Data');
        $input->setExpressionAttributeNames($input->getExpressionAttributeNames() + [
            '#Id'   => 'Id',
            '#Data' => 'Data',
        ]);
        if ($consistentRead) {
            $input->setConsistentRead(true);
        }
        if (null !== $after) {
            $input->setExclusiveStartKey($this->key($name, $after));
        }

        return $input;
    }

    /**
     * @return array{Name: AttributeValue, Id: AttributeValue}
     */
    private function key(string $name, string $id): array
    {
        return [
            'Name' => new AttributeValue([
                'S' => $name,
            ]),
            'Id' => new AttributeValue([
                'S' => $id,
            ]),
        ];
    }

    public function buildDeleteItemInput(string $table, string $name, string $id): DeleteItemInput
    {
        return new DeleteItemInput([
            'TableName' => $table,
            'Key'       => [
                'Name' => new AttributeValue([
                    'S' => $name,
                ]),
                'Id' => new AttributeValue([
                    'S' => $id,
                ]),
            ],
        ]);
    }
}
