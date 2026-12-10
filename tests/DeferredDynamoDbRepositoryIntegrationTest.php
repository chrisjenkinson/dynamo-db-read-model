<?php

declare(strict_types=1);

namespace chrisjenkinson\DynamoDbReadModel\Tests;

use AsyncAws\Core\Configuration;
use AsyncAws\DynamoDb\DynamoDbClient;
use AsyncAws\DynamoDb\Exception\TransactionCanceledException;
use AsyncAws\DynamoDb\ValueObject\AttributeValue;
use AsyncAws\DynamoDb\ValueObject\TransactWriteItem;
use Broadway\ReadModel\Testing\RepositoryTestReadModel;
use Broadway\Serializer\SimpleInterfaceSerializer;
use chrisjenkinson\DynamoDbReadModel\DeferredOperation;
use chrisjenkinson\DynamoDbReadModel\DynamoDbRepositoryFactory;
use chrisjenkinson\DynamoDbReadModel\DynamoDbTableManager;
use chrisjenkinson\DynamoDbReadModel\Exception\UnexpectedReadModel;
use chrisjenkinson\DynamoDbReadModel\InputBuilder;
use chrisjenkinson\DynamoDbReadModel\JsonEncoder;
use chrisjenkinson\DynamoDbReadModel\ReadModelSnapshotStore;
use PHPUnit\Framework\TestCase;

final class DeferredDynamoDbRepositoryIntegrationTest extends TestCase
{
    private const TABLE_NAME = 'deferred-table';

    private const REPOSITORY_NAME = 'name';

    public function test_deferred_save_flush_can_be_read_by_an_immediate_repository(): void
    {
        $factory = $this->createFactory();

        $deferred = $factory->createDeferred(self::REPOSITORY_NAME, RepositoryTestReadModel::class);
        $model    = new RepositoryTestReadModel('id', 'name', 'foo', []);

        $deferred->save($model);
        self::assertNull($factory->create(self::REPOSITORY_NAME, RepositoryTestReadModel::class)->find('id'));

        $deferred->flush();

        self::assertEquals($model, $factory->create(self::REPOSITORY_NAME, RepositoryTestReadModel::class)->find('id'));
    }

    public function test_deferred_remove_flush_can_be_read_by_an_immediate_repository(): void
    {
        $factory = $this->createFactory();
        $model   = new RepositoryTestReadModel('id', 'name', 'foo', []);

        $factory->create(self::REPOSITORY_NAME, RepositoryTestReadModel::class)->save($model);

        $deferred = $factory->createDeferred(self::REPOSITORY_NAME, RepositoryTestReadModel::class);
        $deferred->remove('id');
        self::assertEquals($model, $factory->create(self::REPOSITORY_NAME, RepositoryTestReadModel::class)->find('id'));

        $deferred->flush();

        self::assertNull($factory->create(self::REPOSITORY_NAME, RepositoryTestReadModel::class)->find('id'));
    }

    public function test_deferred_queries_merge_staged_saves_and_removes_against_dynamodb(): void
    {
        $factory = $this->createFactory();

        $persisted = new RepositoryTestReadModel('persisted', 'persisted', 'matched', []);
        $dirty     = new RepositoryTestReadModel('dirty', 'dirty', 'matched', []);

        $factory->create(self::REPOSITORY_NAME, RepositoryTestReadModel::class)->save($persisted);

        $deferred = $factory->createDeferred(self::REPOSITORY_NAME, RepositoryTestReadModel::class);
        $deferred->remove('persisted');
        $deferred->save($dirty);

        self::assertEquals([$dirty], $deferred->findAll());
        self::assertEquals([$dirty], $deferred->findBy([
            'foo' => 'matched',
        ]));
    }

    public function test_deferred_id_list_lookup_merges_staged_and_persisted_models_in_requested_order_before_filtering(): void
    {
        $factory = $this->createFactory();

        $persistedMatching = new RepositoryTestReadModel('persisted-matching', 'persisted-matching', 'matched', []);
        $persistedOther    = new RepositoryTestReadModel('persisted-other', 'persisted-other', 'other', []);
        $dirty             = new RepositoryTestReadModel('dirty', 'dirty', 'matched', []);

        $immediate = $factory->create(self::REPOSITORY_NAME, RepositoryTestReadModel::class);
        $immediate->save($persistedMatching);
        $immediate->save($persistedOther);

        $deferred = $factory->createDeferred(self::REPOSITORY_NAME, RepositoryTestReadModel::class);
        $deferred->save($dirty);

        self::assertEquals([$persistedMatching, $dirty], $deferred->findBy([
            'id'  => ['persisted-other', 'persisted-matching', 'dirty'],
            'foo' => 'matched',
        ]));
    }

    public function test_deferred_queries_reject_rows_whose_physical_id_does_not_match_the_payload_id(): void
    {
        $factory = $this->createFactory();
        $this->putSerializedReadModel('physical-id', new RepositoryTestReadModel('payload-id', 'name', 'foo', []));

        $this->expectException(UnexpectedReadModel::class);

        $factory->createDeferred(self::REPOSITORY_NAME, RepositoryTestReadModel::class)->findAll();
    }

    public function test_prepared_transaction_keeps_pending_writes_on_rejection_and_invalidates_snapshots_on_commit(): void
    {
        $factory   = $this->createFactory();
        $immediate = $factory->create(self::REPOSITORY_NAME, RepositoryTestReadModel::class);
        $deferred  = $factory->createDeferred(self::REPOSITORY_NAME, RepositoryTestReadModel::class);
        $reader    = (new DynamoDbRepositoryFactory($this->createClient(), new SimpleInterfaceSerializer(), self::TABLE_NAME, new ReadModelSnapshotStore()))
            ->create(self::REPOSITORY_NAME, RepositoryTestReadModel::class);
        $old     = new RepositoryTestReadModel('changed', 'old state', 'foo', []);
        $new     = new RepositoryTestReadModel('changed', 'new state', 'foo', []);
        $removed = new RepositoryTestReadModel('removed', 'remove me', 'foo', []);
        $immediate->save($old);
        $immediate->save($removed);
        $deferred->save($new);
        $deferred->remove('removed');

        $batch     = $deferred->prepareTransaction();
        $client    = $this->createClient();
        $markerKey = [
            'Name' => new AttributeValue([
                'S' => 'event-markers',
            ]),
            'Id' => new AttributeValue([
                'S' => 'event',
            ]),
        ];
        self::assertEquals($removed, $immediate->find('removed'));

        try {
            $client->transactWriteItems([
                'TransactItems' => [
                    ...$batch->actions(), new TransactWriteItem([
                        'Put' => [
                            'TableName'           => self::TABLE_NAME,
                            'Item'                => $markerKey,
                            'ConditionExpression' => 'attribute_exists(Id)',
                        ],
                    ])],
            ])->resolve();
            self::fail('The marker condition should reject the transaction');
        } catch (TransactionCanceledException $exception) {
            self::assertSame('ConditionalCheckFailed', $exception->getCancellationReasons()[2]->getCode());
        }

        self::assertSame([], $client->getItem([
            'TableName'      => self::TABLE_NAME,
            'Key'            => $markerKey,
            'ConsistentRead' => true,
        ])->getItem());
        self::assertEquals($old, $reader->find('changed'));
        self::assertEquals($removed, $reader->find('removed'));
        self::assertEquals([
            new DeferredOperation(DeferredOperation::REMOVE, 'removed'),
            new DeferredOperation(DeferredOperation::SAVE, 'changed', $new),
        ], $deferred->pendingOperations());

        $client->transactWriteItems([
            'TransactItems' => [
                ...$batch->actions(), new TransactWriteItem([
                    'Put' => [
                        'TableName' => self::TABLE_NAME,
                        'Item'      => $markerKey,
                    ],
                ])],
        ])->resolve();
        self::assertNotEmpty($client->getItem([
            'TableName'      => self::TABLE_NAME,
            'Key'            => $markerKey,
            'ConsistentRead' => true,
        ])->getItem());
        self::assertEquals($new, $reader->find('changed'));
        self::assertNull($reader->find('removed'));

        $immediate->save($removed);
        self::assertEquals($removed, $reader->find('removed'));
        $batch->confirmCommitted();
        self::assertSame([], $deferred->pendingOperations());

        $immediate->save($old);
        $immediate->save($removed);
        self::assertEquals($old, $reader->find('changed'));
        self::assertEquals($removed, $reader->find('removed'));
    }

    public function test_confirmation_keeps_the_managed_instance_of_the_committed_save(): void
    {
        $deferred = $this->createFactory()->createDeferred(self::REPOSITORY_NAME, RepositoryTestReadModel::class);
        $deferred->save(new RepositoryTestReadModel('saved', 'new state', 'foo', []));
        $managed = $deferred->find('saved');
        self::assertInstanceOf(RepositoryTestReadModel::class, $managed);
        $batch = $deferred->prepareTransaction();

        $this->createClient()->transactWriteItems([
            'TransactItems' => $batch->actions(),
        ])->resolve();
        $batch->confirmCommitted();

        self::assertSame($managed, $deferred->find('saved'));
    }

    public function test_confirmation_preserves_a_new_save_and_a_restaged_removal_for_the_same_ids(): void
    {
        $factory   = $this->createFactory();
        $deferred  = $factory->createDeferred(self::REPOSITORY_NAME, RepositoryTestReadModel::class);
        $immediate = $factory->create(self::REPOSITORY_NAME, RepositoryTestReadModel::class);
        $saved     = new RepositoryTestReadModel('saved', 'first state', 'foo', []);
        $new       = new RepositoryTestReadModel('saved', 'new state', 'foo', []);
        $removed   = new RepositoryTestReadModel('123', 'remove me', 'foo', []);
        $deferred->save($saved);
        $deferred->remove('123');
        $batch = $deferred->prepareTransaction();

        $deferred->save($new);
        $newerManaged = $deferred->find('saved');
        self::assertInstanceOf(RepositoryTestReadModel::class, $newerManaged);
        $deferred->remove('123');
        $this->createClient()->transactWriteItems([
            'TransactItems' => $batch->actions(),
        ])->resolve();
        $batch->confirmCommitted();

        self::assertEquals($saved, $immediate->find('saved'));
        self::assertSame($newerManaged, $deferred->find('saved'));
        self::assertEquals($new, $deferred->find('saved'));
        $immediate->save($removed);
        $deferred->flush();
        self::assertEquals($new, $immediate->find('saved'));
        self::assertNull($immediate->find('123'));
    }

    private function createFactory(): DynamoDbRepositoryFactory
    {
        $client = $this->createClient();

        $tableManager = new DynamoDbTableManager($client, new InputBuilder(), self::TABLE_NAME);
        $tableManager->deleteTable();
        $tableManager->createTable();

        return new DynamoDbRepositoryFactory($client, new SimpleInterfaceSerializer(), self::TABLE_NAME, new ReadModelSnapshotStore());
    }

    private function putSerializedReadModel(string $physicalId, RepositoryTestReadModel $model): void
    {
        $this->createClient()
            ->putItem([
                'TableName' => self::TABLE_NAME,
                'Item'      => [
                    'Name' => new AttributeValue([
                        'S' => self::REPOSITORY_NAME,
                    ]),
                    'Id' => new AttributeValue([
                        'S' => $physicalId,
                    ]),
                    'Data' => new AttributeValue([
                        'S' => (new JsonEncoder())->encode((new SimpleInterfaceSerializer())->serialize($model)),
                    ]),
                ],
            ])->resolve();
    }

    private function createClient(): DynamoDbClient
    {
        return new DynamoDbClient(Configuration::create([
            'endpoint'        => $this->requiredEnvironmentVariable('DYNAMODB_ENDPOINT'),
            'accessKeyId'     => $this->requiredEnvironmentVariable('AWS_ACCESS_KEY_ID'),
            'accessKeySecret' => $this->requiredEnvironmentVariable('AWS_SECRET_ACCESS_KEY'),
        ]));
    }

    private function requiredEnvironmentVariable(string $name): string
    {
        $value = getenv($name);

        if (false === $value || '' === $value) {
            throw new \RuntimeException(sprintf('Required environment variable "%s" is not set.', $name));
        }

        return $value;
    }
}
