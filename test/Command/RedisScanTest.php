<?php declare(strict_types=1);

namespace Amp\Redis\Command;

use Amp\Redis\Connection\RedisLink;
use Amp\Redis\Protocol\RedisValue;
use Amp\Redis\RedisClient;
use PHPUnit\Framework\TestCase;

class RedisScanTest extends TestCase
{
    public function testScanPreservesCountAfterEmptyPage(): void
    {
        $link = $this->createMock(RedisLink::class);
        $link->expects(self::exactly(4))->method('execute')->willReturnCallback(
            static function (string $command, array $parameters): RedisValue {
                self::assertSame(['MATCH', 'f*', 'COUNT', 16], \array_slice($parameters, 2));

                return $parameters[1] === 0 ? new RedisValue(['7', []]) : new RedisValue(['0', ['foo', '1']]);
            },
        );

        $client = new RedisClient($link);
        self::assertSame([['foo', '1']], \iterator_to_array($client->getMap('map')->scan('f*', 16)));
        self::assertSame([['foo', 1.0]], \iterator_to_array($client->getSortedSet('set')->scan('f*', 16)));
    }
}
