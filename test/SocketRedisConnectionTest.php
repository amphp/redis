<?php declare(strict_types=1);

namespace Amp\Redis;

use Amp\PHPUnit\AsyncTestCase;
use Amp\Redis\Connection\SocketRedisConnection;
use function Amp\ByteStream\buffer;
use function Amp\Socket\createSocketPair;

final class SocketRedisConnectionTest extends AsyncTestCase
{
    public function testSendPreservesEmptyAndBinaryArguments(): void
    {
        [$client, $peer] = createSocketPair();
        $connection = new SocketRedisConnection($client);
        $connection->send('SET', '', "a\0\r\nb");
        $connection->send('PING');
        $connection->close();

        self::assertSame(
            "*3\r\n$3\r\nSET\r\n$0\r\n\r\n$5\r\na\0\r\nb\r\n*1\r\n$4\r\nPING\r\n",
            buffer($peer),
        );
    }

    public function testSendWithoutArguments(): void
    {
        [$client, $peer] = createSocketPair();
        $connection = new SocketRedisConnection($client);
        $connection->send();
        $connection->close();

        self::assertSame("*0\r\n\r\n", buffer($peer));
    }
}
