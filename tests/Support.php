<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Tests;

use Tak\Asyncio\Loop;

use Tak\Asyncio\Socket\StreamSocket;

use Tak\Asyncio\Database\Config;

use Tak\Asyncio\Process\Result;

use function Tak\Asyncio\async;

use function Tak\Asyncio\delay;

use function Tak\Asyncio\Process\run;

use function Tak\Asyncio\Socket\listen;

use function Tak\Asyncio\Socket\connect;

final class Skipped extends \Exception {
}

final class Failed extends \Exception {
}

abstract class Suite {
	public const array SERVICES = array(
		'mysql'=>'mysql://asyncio:secret@127.0.0.1:3306/asyncio',
		'mariadb'=>'mysql://asyncio:secret@127.0.0.1:3307/asyncio',
		'postgresql'=>'postgresql://asyncio:secret@127.0.0.1:5432/asyncio',
		'mongodb'=>'mongodb://127.0.0.1:27017/asyncio',
		'redis'=>'redis://127.0.0.1:6379',
		'redis_auth'=>'redis://:secret@127.0.0.1:6380/2',
		'redis_tls'=>'rediss://:secret@127.0.0.1:6381?verify=0',
		'nats'=>'nats://127.0.0.1:4222',
		'mqtt'=>'mqtt://127.0.0.1:1883',
		'amqp'=>'amqp://guest:guest@127.0.0.1:5672',
		'kafka'=>'kafka://127.0.0.1:9092'
	);

	public const bool WINDOWS = PHP_OS_FAMILY === 'Windows';
	public const float REFUSAL = self::WINDOWS ? 4.0 : 0.0;

	static public array $tests = array();
	static public array $origins = array();
	static public int $assertions = 0;
	static public array $servers = array();
	static public array $reachable = array();
	static public float $stress = 1;

	static public function dsn(string $name) : string {
		$dsn = self::service($name);
		self::reachable($dsn) || skip('The '.$name.' server is not reachable');
		return $dsn;
	}
	static public function service(string $name) : string {
		return getenv('ASYNCIO_'.strtoupper($name)) ?: self::SERVICES[$name];
	}
	static public function reachable(string $dsn) : bool {
		if(array_key_exists($dsn,self::$reachable) === false){
			self::$reachable[$dsn] = false;
			if(preg_match('~^[a-z0-9+.-]+://(?:[^@/]*@)?(\[[^\]]+\]|[^:/?,]+)(?::(\d+))?~i',$dsn,$match) === 1){
				try {
					$socket = connect(trim($match[1],'[]'),intval($match[2] ?? 0),2);
					self::$reachable[$dsn] = $socket !== false;
					$socket === false || $socket->close();
				} catch(\Throwable){
				}
			}
		}
		return self::$reachable[$dsn];
	}
	static public function scale(int $amount,int $minimum = 1) : int {
		return max($minimum,intval(round($amount * self::$stress)));
	}
	static public function cleanup() : void {
		foreach(array_reverse(self::$servers) as $server){
			try {
				$server->close();
			} catch(\Throwable){
			}
		}
		self::$servers = array();
	}
}

function test(string $name,callable $callback) : void {
	Suite::$tests[$name] = $callback;
	Suite::$origins[$name] = basename(strval(debug_backtrace(DEBUG_BACKTRACE_IGNORE_ARGS,1)[0]['file'] ?? null),'Test.php');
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

function certificates() : array {
	static $files = null;
	if(is_null($files) === false){
		return $files;
	}
	extension_loaded('openssl') || skip('The openssl extension is not loaded');
	$directory = sys_get_temp_dir().DIRECTORY_SEPARATOR.'asyncio-certs-'.getmypid();
	is_dir($directory) || mkdir($directory,0700,true);
	$config = $directory.DIRECTORY_SEPARATOR.'openssl.cnf';
	file_put_contents($config,implode(chr(10),array(
		'[req]','default_bits = 2048','distinguished_name = dn','[dn]',
		'[ca]','basicConstraints = critical,CA:TRUE','keyUsage = critical,keyCertSign,cRLSign','subjectKeyIdentifier = hash',
		'[server]','basicConstraints = CA:FALSE','keyUsage = critical,digitalSignature,keyEncipherment','extendedKeyUsage = serverAuth','subjectAltName = DNS:localhost,DNS:*.asyncio.test,DNS:asyncio.test,IP:127.0.0.1,IP:::1',
		'[other]','basicConstraints = CA:FALSE','extendedKeyUsage = serverAuth','subjectAltName = DNS:other.test',
		'[client]','basicConstraints = CA:FALSE','keyUsage = critical,digitalSignature','extendedKeyUsage = clientAuth'
	)));
	$make = static function(string $name,string $section,? array $issuer) use($directory,$config) : array {
		$key = openssl_pkey_new(array('private_key_type'=>OPENSSL_KEYTYPE_EC,'curve_name'=>'prime256v1','config'=>$config));
		$request = openssl_csr_new(array('commonName'=>$name),$key,array('config'=>$config,'digest_alg'=>'sha256'));
		$certificate = openssl_csr_sign($request,$issuer['certificate'] ?? null,$issuer['key'] ?? $key,2,array('config'=>$config,'digest_alg'=>'sha256','x509_extensions'=>$section),random_int(1,PHP_INT_MAX));
		$files = array('cert'=>$directory.DIRECTORY_SEPARATOR.$name.'.pem','key'=>$directory.DIRECTORY_SEPARATOR.$name.'.key');
		openssl_x509_export_to_file($certificate,$files['cert']);
		openssl_pkey_export_to_file($key,$files['key'],null,array('config'=>$config));
		return $files + array('certificate'=>$certificate,'key_object'=>$key);
	};
	$sign = static fn(array $entry) : array => array('certificate'=>$entry['certificate'],'key'=>$entry['key_object']);
	$ca = $make('asyncio-ca','ca',null);
	$rogue = $make('rogue-ca','ca',null);
	$server = $make('localhost','server',$sign($ca));
	$other = $make('other.test','other',$sign($ca));
	$client = $make('asyncio-client','client',$sign($ca));
	$stranger = $make('stranger','client',$sign($rogue));
	register_shutdown_function(static function() use($directory) : void {
		array_map(unlink(...),glob($directory.DIRECTORY_SEPARATOR.'*'));
		@rmdir($directory);
	});
	return $files = array(
		'ca'=>$ca['cert'],'rogue'=>$rogue['cert'],
		'cert'=>$server['cert'],'key'=>$server['key'],
		'other_cert'=>$other['cert'],'other_key'=>$other['key'],
		'client_cert'=>$client['cert'],'client_key'=>$client['key'],
		'stranger_cert'=>$stranger['cert'],'stranger_key'=>$stranger['key'],
		'fingerprint'=>openssl_x509_fingerprint($server['certificate'],'sha256'),
		'config'=>$config
	);
}

function eventually(callable $condition,float $timeout = 2,string $message = 'The condition never became true') : void {
	$deadline = microtime(true) + $timeout;
	while($condition() == false){
		microtime(true) > $deadline and throw new Failed($message);
		delay(0.002);
	}
	Suite::$assertions++;
}

function memory(callable $callback) : int {
	gc_collect_cycles();
	$before = memory_get_usage();
	memory_reset_peak_usage();
	$callback();
	return memory_get_peak_usage() - $before;
}

function script(string $scenario,array $arguments = array(),mixed ...$options) : Result {
	static $extension = null;
	$command = array(PHP_BINARY,'-d','display_errors=stderr');
	if(Loop::name() === 'Swoole'){
		$extension ??= run(array(PHP_BINARY,'-r','echo intval(extension_loaded("swoole"));'))->stdout === '1' ? false : (getenv('ASYNCIO_SWOOLE') ?: 'swoole');
		$extension === false || array_push($command,'-d','extension='.$extension);
	}
	array_push($command,__DIR__.DIRECTORY_SEPARATOR.'fixtures'.DIRECTORY_SEPARATOR.'loop.php',Loop::name(),$scenario,...$arguments);
	return run($command,...$options + array('timeout'=>20));
}

?>