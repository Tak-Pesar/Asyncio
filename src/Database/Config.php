<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database;

use Tak\Asyncio\Socket\TlsContext;

final class Config {
	public const array PORTS = array(
		'mysql'=>3306,
		'postgresql'=>5432,
		'mongodb'=>27017,
		'redis'=>6379,
		'sqlite'=>0
	);
	public const array ALIASES = array(
		'mariadb'=>'mysql',
		'postgres'=>'postgresql',
		'pgsql'=>'postgresql',
		'pg'=>'postgresql',
		'mongo'=>'mongodb',
		'rediss'=>'redis',
		'sqlite3'=>'sqlite'
	);

	public function __construct(
		public string $driver,
		public string $host = '127.0.0.1',
		public ? int $port = null,
		public ? string $socket = null,
		public ? string $username = null,
		public ? string $password = null,
		public ? string $database = null,
		public ? TlsContext $tls = null,
		public float $connectTimeout = 10,
		public float $timeout = -1,
		public int $maxPacketSize = 1 << 26,
		public array $options = array()
	){
		$this->driver = strtolower($this->driver);
		if(array_key_exists($this->driver,self::ALIASES)){
			$this->driver = self::ALIASES[$this->driver];
		}
		if(is_null($this->port) and array_key_exists($this->driver,self::PORTS)){
			$this->port = self::PORTS[$this->driver];
		}
	}
	public static function parse(string $dsn) : self {
		if(preg_match('/^(?<scheme>[a-z0-9]+):(?<path>[^\/].*|\/\/\/.*|)$/i',$dsn,$match) and in_array(strtolower($match['scheme']),array('sqlite','sqlite3'))){
			$path = str_starts_with($match['path'],'///') ? substr($match['path'],2) : $match['path'];
			$query = array();
			if(str_contains($path,chr(63))){
				parse_str(substr($path,strpos($path,chr(63)) + 1),$query);
				$path = substr($path,0,strpos($path,chr(63)));
			}
			return new self(driver : 'sqlite',database : $path === strval(null) ? ':memory:' : rawurldecode($path),options : $query);
		}
		$parts = parse_url($dsn);
		if($parts === false or isset($parts['scheme']) === false){
			throw new \InvalidArgumentException('Invalid database DSN !');
		}
		$scheme = strtolower($parts['scheme']);
		$query = array();
		if(isset($parts['query'])){
			parse_str($parts['query'],$query);
		}
		$take = static function(string ...$names) use(&$query) : mixed {
			$value = null;
			foreach($names as $name){
				if(array_key_exists($name,$query)){
					$value ??= $query[$name];
					unset($query[$name]);
				}
			}
			return $value;
		};
		$flag = static fn(mixed $value,bool $default) : bool => is_null($value) ? $default : in_array(strtolower(strval($value)),array('1','true','yes','on','require','required'),true);
		$tls = null;
		$secure = $take('tls','ssl');
		$verify = $take('verify','tls_verify');
		$ca = $take('ca','cafile');
		$certificate = $take('cert','certificate');
		$key = $take('key');
		$peer = $take('peer','peer_name');
		if($flag($secure,$scheme === 'rediss' || is_null($ca) === false || is_null($certificate) === false)){
			$tls = new TlsContext(
				certificateFile : $certificate,
				privateKeyFile : $key,
				verifyPeer : $flag($verify,true),
				verifyPeerName : $flag($verify,true),
				peerName : $peer,
				caFile : $ca
			);
		}
		$database = isset($parts['path']) ? rawurldecode(ltrim($parts['path'],chr(47))) : null;
		$connectTimeout = $take('connect_timeout','connectTimeout');
		$timeout = $take('timeout');
		$maxPacketSize = $take('max_packet_size','maxPacketSize');
		return new self(
			driver : $scheme,
			host : isset($parts['host']) ? trim(rawurldecode($parts['host']),'[]') : '127.0.0.1',
			port : $parts['port'] ?? null,
			socket : $take('socket','unix_socket'),
			username : isset($parts['user']) ? rawurldecode($parts['user']) : null,
			password : isset($parts['pass']) ? rawurldecode($parts['pass']) : null,
			database : $database === strval(null) ? null : $database,
			tls : $tls,
			connectTimeout : is_null($connectTimeout) ? 10 : floatval($connectTimeout),
			timeout : is_null($timeout) ? -1 : floatval($timeout),
			maxPacketSize : is_null($maxPacketSize) ? 1 << 26 : intval($maxPacketSize),
			options : $query
		);
	}
	public function option(string $name,mixed $default = null) : mixed {
		return array_key_exists($name,$this->options) ? $this->options[$name] : $default;
	}
	public function flag(string $name,bool $default = false) : bool {
		$value = $this->option($name);
		if(is_null($value)){
			return $default;
		} else {
			return is_bool($value) ? $value : in_array(strtolower(strval($value)),array('1','true','yes','on'),true);
		}
	}
	public function __debugInfo() : array {
		return array(
			'driver'=>$this->driver,
			'host'=>$this->host,
			'port'=>$this->port,
			'socket'=>$this->socket,
			'username'=>$this->username,
			'password'=>is_null($this->password) ? null : str_repeat(chr(42),8),
			'database'=>$this->database,
			'tls'=>is_null($this->tls) === false,
			'options'=>$this->options
		);
	}
}

?>