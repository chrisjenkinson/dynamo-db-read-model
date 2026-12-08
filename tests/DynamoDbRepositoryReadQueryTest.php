<?php

declare(strict_types=1);

namespace chrisjenkinson\DynamoDbReadModel\Tests;

use AsyncAws\DynamoDb\DynamoDbClient;
use AsyncAws\DynamoDb\Input\GetItemInput;
use AsyncAws\DynamoDb\Input\QueryInput;
use AsyncAws\DynamoDb\Result\GetItemOutput;
use AsyncAws\DynamoDb\Result\QueryOutput;
use AsyncAws\DynamoDb\ValueObject\AttributeValue;
use Broadway\ReadModel\Identifiable;
use Broadway\ReadModel\Testing\RepositoryTestReadModel;
use Broadway\Serializer\SimpleInterfaceSerializer;
use chrisjenkinson\DynamoDbReadModel\DynamoDbRepository;
use chrisjenkinson\DynamoDbReadModel\DynamoDbRepositoryFactory;
use chrisjenkinson\DynamoDbReadModel\Exception\UnexpectedEncodedData;
use chrisjenkinson\DynamoDbReadModel\ReadModelSnapshotStore;
use PHPUnit\Framework\TestCase;

final class DynamoDbRepositoryReadQueryTest extends TestCase
{
    public function test_pages_only_the_requested_rows_and_resumes_after_the_last_key(): void
    {
        $client = $this->createMock(DynamoDbClient::class);
        $client->expects(self::exactly(2))->method('query')->willReturnCallback(function (QueryInput $input): QueryOutput {
            self::assertSame('read-models', $input->getTableName());
            self::assertSame('membership', $input->getExpressionAttributeValues()[':name']->getS());
            self::assertSame(2, $input->getLimit());
            self::assertTrue($input->getConsistentRead());
            $cursor = $input->getExclusiveStartKey();
            $result = $this->createMock(QueryOutput::class);
            if ([] === $cursor) {
                $result->expects(self::once())->method('getItems')->with(true)->willReturn(new \ArrayIterator([$this->row('a'), $this->row('b')]));
                $result->method('getLastEvaluatedKey')->willReturn([
                    'Name' => new AttributeValue([
                        'S' => 'membership',
                    ]),
                    'Id' => new AttributeValue([
                        'S' => 'b',
                    ]),
                ]);

                return $result;
            }

            self::assertSame('membership', $cursor['Name']->getS());
            self::assertSame('b', $cursor['Id']->getS());
            $result->expects(self::once())->method('getItems')->with(true)->willReturn(new \ArrayIterator([$this->row('c')]));
            $result->method('getLastEvaluatedKey')->willReturn([]);

            return $result;
        });
        $repository = $this->repository($client);

        $first = $repository->findPage(null, 2, consistentRead: true);
        self::assertSame(['a', 'b'], array_map(static fn (Identifiable $row): string => $row->getId(), $first->items));
        self::assertSame('b', $first->next);
        $second = $repository->findPage($first->next, 2, consistentRead: true);
        self::assertSame(['c'], array_map(static fn (Identifiable $row): string => $row->getId(), $second->items));
        self::assertNull($second->next);
    }

    public function test_a_consistent_lookup_reads_one_row_and_returns_null_when_missing(): void
    {
        $client = $this->createMock(DynamoDbClient::class);
        $client->expects(self::once())->method('getItem')->willReturnCallback(function (GetItemInput $input): GetItemOutput {
            self::assertSame('missing', $input->getKey()['Id']->getS());
            self::assertSame('membership', $input->getKey()['Name']->getS());
            self::assertTrue($input->getConsistentRead());
            $result = $this->createMock(GetItemOutput::class);
            $result->method('getItem')->willReturn([]);

            return $result;
        });
        self::assertNull($this->repository($client)->findConsistently('missing'));
    }

    public function test_a_consistent_lookup_does_not_treat_a_row_without_data_as_missing(): void
    {
        $client = $this->createMock(DynamoDbClient::class);
        $client->expects(self::once())->method('getItem')->willReturnCallback(function (GetItemInput $input): GetItemOutput {
            $result = $this->createMock(GetItemOutput::class);
            $result->method('getItem')->willReturn(in_array('Id', $input->getExpressionAttributeNames(), true) ? [
                'Id' => new AttributeValue([
                    'S' => 'invalid',
                ]),
            ] : []);

            return $result;
        });
        $this->expectException(UnexpectedEncodedData::class);
        $this->repository($client)->findConsistently('invalid');
    }

    private function repository(DynamoDbClient $client): DynamoDbRepository
    {
        return (new DynamoDbRepositoryFactory($client, new SimpleInterfaceSerializer(), 'read-models', new ReadModelSnapshotStore()))
            ->create('membership', RepositoryTestReadModel::class);
    }

    /**
     * @return array<string, AttributeValue>
     */
    private function row(string $id): array
    {
        $serialized = (new SimpleInterfaceSerializer())->serialize(new RepositoryTestReadModel($id, 'BO', null, []));

        return [
            'Id' => new AttributeValue([
                'S' => $id,
            ]),
            'Data' => new AttributeValue([
                'S' => json_encode($serialized, JSON_THROW_ON_ERROR),
            ]),
        ];
    }
}
