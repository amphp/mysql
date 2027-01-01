<?php declare(strict_types=1);

namespace Amp\Mysql\Test;

use Amp\CancelledException;
use Amp\DeferredCancellation;
use Amp\DeferredFuture;
use Amp\Mysql\Internal\ConnectionProcessor;
use Amp\Mysql\MysqlConnection;
use Amp\Mysql\MysqlLink;
use Amp\Mysql\SocketMysqlConnector;
use Amp\TimeoutCancellation;
use function Amp\Mysql\connect;

class MysqlConnectionTest extends MysqlLinkTest
{
    protected function getLink(bool $useCompression = false): MysqlLink
    {
        return (new SocketMysqlConnector())->connect($this->getConfig($useCompression));
    }

    public function testConnect()
    {
        $connector = new SocketMysqlConnector();

        $db = $connector->connect($this->getConfig());

        $this->assertInstanceOf(MysqlConnection::class, $db);

        /* use an alternative charset... Default is utf8mb4_general_ci */
        $db->useCharacterSet("latin1", "latin1_general_ci");

        $db->close();
    }

    /**
     * @depends testConnect
     */
    public function testConnectCancellationBeforeConnect()
    {
        $this->expectException(CancelledException::class);

        $connector = new SocketMysqlConnector();

        $source = new DeferredCancellation();
        $cancellation = $source->getCancellation();
        $source->cancel();
        $connector->connect($this->getConfig(), $cancellation);
    }

    /**
     * @depends testConnectCancellationBeforeConnect
     */
    public function testConnectCancellationAfterConnect()
    {
        $connector = new SocketMysqlConnector();

        $source = new DeferredCancellation();
        $cancellation = $source->getCancellation();
        $connection = $connector->connect($this->getConfig(), $cancellation);
        $this->assertInstanceOf(MysqlConnection::class, $connection);
        $source->cancel();
    }

    /**
     * @depends testConnect
     */
    public function testConnectFunction()
    {
        $connection = connect($this->getConfig());
        $this->assertInstanceOf(MysqlConnection::class, $connection);
    }

    /**
     * @depends testConnectFunction
     */
    public function testCancelConnect()
    {
        $this->expectException(CancelledException::class);

        $source = new DeferredCancellation();
        $cancellation = $source->getCancellation();
        $source->cancel();
        connect($this->getConfig(), $cancellation);
    }

    public function testQueryAtPacketBoundary(): void
    {
        $db = $this->getLink();
        $limit = $db->query('SELECT @@max_allowed_packet AS size')->fetchRow()['size'];
        if ($limit <= ConnectionProcessor::MAX_PACKET_SIZE + 1) {
            $this->markTestSkipped('Requires max_allowed_packet above 16 MiB');
        }

        // The command byte and the first alias character fill the packet.
        $length = ConnectionProcessor::MAX_PACKET_SIZE - 2;
        $this->assertSame(['a' => 1], $db->query(\str_pad('SELECT 1 AS ', $length) . 'a')->fetchRow());
        $this->assertSame(['ab' => 1], $db->query(\str_pad('SELECT 1 AS ', $length) . 'ab')->fetchRow());
    }

    public function testDoubleClose()
    {
        $db = $this->getLink();

        $db->close();

        $this->assertTrue($db->isClosed());

        $db->close(); // Should not throw an exception.
    }

    public function testTransactionsCallbacksOnCommit(): void
    {
        $db = $this->getLink();

        $transaction = $db->beginTransaction();
        $transaction->onCommit($this->createCallback(1));
        $transaction->onRollback($this->createCallback(0));
        $transaction->onClose($this->createCallback(1));

        $transaction->commit();
    }

    public function testTransactionsCallbacksOnRollback(): void
    {
        $db = $this->getLink();

        $transaction = $db->beginTransaction();
        $transaction->onCommit($this->createCallback(0));
        $transaction->onRollback($this->createCallback(1));
        $transaction->onClose($this->createCallback(1));

        $transaction->rollback();
    }

    public function testTransactionsCallbacksOnDestruct(): void
    {
        $db = $this->getLink();

        $closed = new DeferredFuture();

        $transaction = $db->beginTransaction();
        $transaction->onCommit($this->createCallback(0));
        $transaction->onRollback($this->createCallback(1));
        $transaction->onClose($this->createCallback(1));
        $transaction->onClose($closed->complete(...));

        unset($transaction);
        $closed->getFuture()->await(new TimeoutCancellation(1));
    }
}
