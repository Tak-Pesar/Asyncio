<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Tests;

use Tak\Asyncio\Loop;

use Tak\Asyncio\Socket\StreamSocket;

use Tak\Asyncio\Database\Config;

use function Tak\Asyncio\async;

use function Tak\Asyncio\delay;

use function Tak\Asyncio\Socket\listen;

use function Tak\Asyncio\Socket\connect;

final class Skipped extends \Exception {
}

final class Failed extends \Exception {
}

abstract class Suite {
	static public array $tests = array();
	static public int $assertions = 0;
	static public array $servers = array();
	static public array $reachable = array();

	static public function dsn(string $name) : string {
		$defaults = array(
			'mysql'=>'mysql://asyncio:secret@127.0.0.1:3306/asyncio',
			'mariadb'=>'mysql://asyncio:secret@127.0.0.1:3307/asyncio',
			'postgresql'=>'postgresql://asyncio:secret@127.0.0.1:5432/asyncio',
			'mongodb'=>'mongodb://127.0.0.1:27017/asyncio',
			'redis'=>'redis://127.0.0.1:6379'
		);
		$dsn = getenv('ASYNCIO_'.strtoupper($name)) ?: $defaults[$name];
		if(array_key_exists($dsn,self::$reachable) === false){
			$config = Config::parse($dsn);
			try {
				$socket = connect($config->host,intval($config->port),2);
				self::$reachable[$dsn] = $socket !== false;
				$socket === false || $socket->close();
			} catch(\Throwable){
				self::$reachable[$dsn] = false;
			}
		}
		self::$reachable[$dsn] || skip('The '.$name.' server is not reachable');
		return $dsn;
	}
	static public function cleanup() : void {
		foreach(self::$servers as $server){
			$server->close();
		}
		self::$servers = array();
	}
}

function test(string $name,callable $callback) : void {
	Suite::$tests[$name] = $callback;
}

function skip(string $reason) : never {
	throw new Skipped($reason);
}

function truthy(mixed $value,string $message = 'The value is not truthy') : void {
	Suite::$assertions++;
	$value || throw new Failed($message);
}

function same(mixed $expected,mixed $actual,string $message = 'The values are not identical') : void {
	Suite::$assertions++;
	if($expected !== $actual){
		throw new Failed($message.chr(10).'    expected : '.describe($expected).chr(10).'    actual   : '.describe($actual));
	}
}

function throws(string $class,callable $callback,? string $contains = null) : \Throwable {
	Suite::$assertions++;
	try {
		$callback();
	} catch(\Throwable $error){
		if($error instanceof $class === false){
			throw new Failed('Expected '.$class.' but '.get_class($error).' was thrown : '.$error->getMessage());
		} else if(is_null($contains) === false and str_contains($error->getMessage(),$contains) === false){
			throw new Failed('Expected the message of '.$class.' to contain `'.$contains.'` , got : '.$error->getMessage());
		}
		return $error;
	}
	throw new Failed('Expected '.$class.' but nothing was thrown');
}

function describe(mixed $value) : string {
	$text = (is_string($value) and preg_match('~[^\x20-\x7e]~',$value)) ? '0x'.bin2hex($value) : var_export($value,true);
	$text = preg_replace('~\s+~',chr(32),$text);
	return strlen($text) > 400 ? substr($text,0,400).' ...' : $text;
}

function serve(callable $handler) : int {
	$server = listen('127.0.0.1',0);
	$server === false and throw new Failed('Could not start a mock server');
	Suite::$servers []= $server;
	async(static function() use($server,$handler) : void {
		try {
			while($client = $server->accept()){
				async(static function() use($client,$handler) : void {
					try {
						$handler($client);
					} catch(\Throwable){
					} finally {
						$client->close();
					}
				});
			}
		} catch(\Throwable){
		}
	});
	return $server->getSockName()['port'];
}

function relay(string $dsn,int $chunk = 0,float $pause = 0,? \Closure $tap = null) : string {
	$config = Config::parse($dsn);
	$pump = static function(StreamSocket $from,StreamSocket $to,string $direction) use($chunk,$pause,$tap) : void {
		try {
			while(is_string($data = $from->read()) and $data !== strval(null)){
				if(is_null($tap) === false and $tap($direction,$data) === false){
					break;
				}
				foreach($chunk > 0 ? str_split($data,$chunk) : array($data) as $piece){
					if($to->write($piece) === false){
						break 2;
					}
					if($pause > 0){
						delay($pause);
					}
				}
			}
		} catch(\Throwable){
		} finally {
			$from->close();
			$to->close();
		}
	};
	$port = serve(static function(StreamSocket $client) use($config,$pump) : void {
		$upstream = connect($config->host,intval($config->port),5);
		if($upstream === false){
			return;
		}
		async($pump,$upstream,$client,'server');
		$pump($client,$upstream,'client');
	});
	$parts = parse_url($dsn);
	$auth = isset($parts['user']) ? rawurlencode(rawurldecode($parts['user'])).(isset($parts['pass']) ? chr(58).rawurlencode(rawurldecode($parts['pass'])) : strval(null)).chr(64) : strval(null);
	return $parts['scheme'].'://'.$auth.'127.0.0.1:'.$port.($parts['path'] ?? strval(null)).(isset($parts['query']) ? chr(63).$parts['query'] : strval(null));
}

function memory(callable $callback) : int {
	gc_collect_cycles();
	$before = memory_get_usage();
	memory_reset_peak_usage();
	$callback();
	return memory_get_peak_usage() - $before;
}

?>