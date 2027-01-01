<?php declare(strict_types=1);

namespace Amp\Redis;

use Amp\Redis\Connection\ReconnectingRedisLink;
use function Amp\async;
use function Amp\delay;

class CloseTest extends IntegrationTest
{
    public function testIdleLinkReleasesLastResponse(): void
    {
        $link = new ReconnectingRedisLink(createRedisConnector($this->getUri()));
        $response = $link->execute('ECHO', ['value']);
        $this->assertSame('value', $response->unwrap());

        $reference = \WeakReference::create($response);
        unset($response);
        delay(0);

        $this->assertNull($reference->get());
        $this->assertSame('PONG', $link->execute('PING', [])->unwrap());
    }

    public function testReconnect(): void
    {
        $redis = $this->createInstance();
        $this->assertEquals('PONG', $redis->echo('PONG'));
        $redis->quit();
        $this->assertEquals('PONG', $redis->echo('PONG'));
    }

    public function testReconnect2(): void
    {
        $redis = $this->createInstance();
        $this->assertEquals('PONG', $redis->echo('PONG'));
        $quitPromise = async(fn () => $redis->quit());
        $promise = async(fn () => $redis->echo('PONG'));
        $quitPromise->await();
        $this->assertEquals('PONG', $promise->await());
    }
}
