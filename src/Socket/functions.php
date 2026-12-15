<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Socket;

use Tak\Asyncio\Loop;

use Swoole\Coroutine\System;

function listen(string $address,int $port,int $backlog = 128) : StreamSocket | false {
	$socket = socketConnector();
	return boolval($socket->bind($address,$port) and $socket->listen($backlog)) ? $socket : false;
}

function socketConnector(int $domain = AF_INET,int $type = SOCK_STREAM,int $protocol = SOL_TCP) : StreamSocket {
	return new StreamSocket($domain,$type,$protocol);
}

function connect(string $host,int $port,float $timeout = -1) : StreamSocket | false {
	foreach(resolve($host,$timeout > 0 ? $timeout : 5) as $address){
		$socket = socketConnector(str_contains($address,chr(58)) ? AF_INET6 : AF_INET);
		if($socket->connect($address,$port,$timeout)){
			return $socket;
		}
	}
	return false;
}

function connectTls(string $host,int $port,TlsContext $context,float $timeout = -1) : StreamSocket | false {
	$socket = connect($host,$port,$timeout);
	if($socket === false){
		return false;
	}
	if(is_null($context->peerName) and filter_var($host,FILTER_VALIDATE_IP) === false){
		$context = clone $context;
		$context->peerName = $host;
	}
	return $socket->setupTls($context) ? $socket : false;
}

function connectUnix(string $path,float $timeout = -1) : StreamSocket | false {
	$socket = socketConnector(AF_UNIX,SOCK_STREAM,0);
	return $socket->connect($path,0,$timeout) ? $socket : false;
}

function resolve(string $host,float $timeout = 5) : array {
	static $cache = array();
	static $hosts = null;
	static $servers = null;
	if(filter_var($host,FILTER_VALIDATE_IP)){
		return array($host);
	}
	$host = strtolower(rtrim($host,chr(46)));
	if(isset($cache[$host]) and $cache[$host]['expires'] > time()){
		return $cache[$host]['addresses'];
	}
	if(is_null($hosts)){
		$hosts = array();
		$file = PHP_OS_FAMILY === 'Windows' ? getenv('SystemRoot').'\\System32\\drivers\\etc\\hosts' : '/etc/hosts';
		$lines = is_readable($file) ? file($file,FILE_IGNORE_NEW_LINES | FILE_SKIP_EMPTY_LINES) : array();
		foreach($lines as $line){
			$parts = preg_split('/\s+/',trim(strval(strstr($line.chr(35),chr(35),true))),-1,PREG_SPLIT_NO_EMPTY);
			$address = array_shift($parts);
			if(is_null($address) === false and filter_var($address,FILTER_VALIDATE_IP)){
				foreach($parts as $name){
					$hosts[strtolower($name)] []= $address;
				}
			}
		}
		foreach($hosts as $name => $addresses){
			usort($addresses,static fn(string $a,string $b) : int => str_contains($a,chr(58)) <=> str_contains($b,chr(58)));
			$hosts[$name] = $addresses;
		}
		$hosts['localhost'] ??= array('127.0.0.1');
	}
	if(isset($hosts[$host])){
		return $hosts[$host];
	}
	$addresses = array();
	$ttl = 60;
	if(Loop::name() === 'Swoole'){
		$address = System::dnsLookup($host,$timeout);
		$addresses = is_string($address) ? array($address) : array();
	} else {
		if(is_null($servers)){
			$servers = array();
			$lines = is_readable('/etc/resolv.conf') ? file('/etc/resolv.conf',FILE_IGNORE_NEW_LINES | FILE_SKIP_EMPTY_LINES) : array();
			foreach($lines as $line){
				if(preg_match('/^\s*nameserver\s+([^\s%]+)/i',$line,$match) and filter_var($match[1],FILTER_VALIDATE_IP)){
					$servers []= $match[1];
				}
			}
		}
		if(empty($servers)){
			$found = gethostbynamel($host);
			$addresses = is_array($found) ? $found : array();
		}
		foreach(array(1,28) as $type){
			foreach($servers as $server){
				if(empty($addresses)){
					$id = random_int(0,0xffff);
					$packet = pack('n6',$id,0x0100,1,0,0,0);
					foreach(explode(chr(46),$host) as $label){
						$packet .= chr(strlen($label)).$label;
					}
					$packet .= chr(0).pack('n2',$type,1);
					$socket = socketConnector(str_contains($server,chr(58)) ? AF_INET6 : AF_INET,SOCK_DGRAM,SOL_UDP);
					try {
						if($socket->connect($server,53,$timeout) and $socket->write($packet,$timeout)){
							$response = $socket->read(null,$timeout);
							if(is_string($response) and strlen($response) >= 12){
								$header = unpack('nid/nflags/nquestions/nanswers',$response);
								if($header['id'] === $id and ($header['flags'] & 0x800f) === 0x8000){
									$skip = static function(string $data,int $offset) : int {
										while($offset < strlen($data)){
											$length = ord($data[$offset]);
											if($length === 0){
												return $offset + 1;
											} else if(($length & 0xc0) === 0xc0){
												return $offset + 2;
											} else {
												$offset += $length + 1;
											}
										}
										return $offset;
									};
									$offset = 12;
									for($i = 0;$i < $header['questions'];$i++){
										$offset = $skip($response,$offset) + 4;
									}
									for($i = 0;$i < $header['answers'] and $offset + 10 <= strlen($response);$i++){
										$offset = $skip($response,$offset);
										$record = unpack('ntype/nclass/Nttl/nlength',$response,$offset);
										$offset += 10;
										if($record['type'] === $type and in_array($record['length'],array(4,16))){
											$addresses []= inet_ntop(substr($response,$offset,$record['length']));
											$ttl = max(1,min($ttl,$record['ttl']));
										}
										$offset += $record['length'];
									}
								}
							}
						}
					} catch(\Throwable){
					} finally {
						$socket->close();
					}
				}
			}
		}
	}
	if(empty($addresses)){
		throw new \RuntimeException('Could not resolve host : '.$host);
	}
	$cache[$host] = array('addresses'=>$addresses,'expires'=>time() + $ttl);
	return $addresses;
}

function createSocketPair(? array $context = null,int $chunkSize = PHP_INT_MAX) : array {
	try {
		set_error_handler(static function(int $errno,string $errstr) : bool {
			throw new \RuntimeException(sprintf('Failed to create socket pair , %s %d',$errstr,$errno));
		});
		$domain = intval(PHP_OS_FAMILY === 'Windows' ? STREAM_PF_INET : STREAM_PF_UNIX);
		$sockets = stream_socket_pair($domain,STREAM_SOCK_STREAM,STREAM_IPPROTO_IP);
		if($sockets === false){
			throw new \RuntimeException('Failed to create socket pair: Unknown error.');
		}
		foreach($sockets as $i => $socket){
			@stream_set_blocking($socket,false);
			@stream_set_chunk_size($socket,min($chunkSize,0x7fffffff));
			if($context){
				@stream_context_set_options($socket,$context);
			}
			$rawSocket = @socket_import_stream($socket);
			@socket_set_option($rawSocket,SOL_SOCKET,TCP_NODELAY,1);
			$sockets[$i] = new class($rawSocket) extends StreamSocket {
				public function __construct(protected object $socket){
				}
			};
		}
		return $sockets;
	} finally {
		restore_error_handler();
	}
}

?>