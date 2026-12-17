<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Socket;

use Tak\Asyncio\Loop;

use Tak\Asyncio\Cancellation;

use Tak\Asyncio\Dns\Resolver;

use Tak\Asyncio\Errors\TimeoutError;

use function Tak\Asyncio\cancellation;

use function Tak\Asyncio\Dns\resolver;

final class Connector {
	private array $proxies = array();
	private array $stats = array('attempts'=>0,'connected'=>0,'failed'=>0);

	public function __construct(private readonly ? Resolver $resolver = null,private readonly float $timeout = 10,Proxy | string | array | null $proxy = null,private readonly bool $noDelay = true,private readonly bool $keepAlive = true,private readonly ? string $bindTo = null,private readonly ? int $family = null,private readonly int $maxAddresses = 4){
		foreach(is_array($proxy) ? $proxy : array_filter(array($proxy)) as $hop){
			$this->proxies []= is_string($hop) ? Proxy::parse($hop) : $hop;
		}
	}
	public function connect(string $host,int $port,? TlsContext $tls = null,? Cancellation $cancellation = null,? float $timeout = null) : StreamSocket {
		$timeout ??= $this->timeout;
		$deadline = $timeout > 0 ? microtime(true) + $timeout : null;
		$remaining = static function() use($deadline,$host,$port) : float {
			if(is_null($deadline)){
				return -1;
			}
			$left = $deadline - microtime(true);
			return $left > 0 ? $left : throw new TimeoutError('Connecting to '.$host.chr(58).$port.' timed out');
		};
		$host = trim($host,'[]');
		$first = $this->proxies[0] ?? null;
		$endpoint = is_null($first) ? array($host,$port) : array($first->host,$first->port);
		$resolver = $this->resolver ?? resolver();
		try {
			$addresses = $resolver->resolve($endpoint[0],$this->family,$cancellation);
		} catch(\Throwable $error){
			$this->stats['failed']++;
			throw new ConnectError($error->getMessage(),0,$error);
		}
		if(is_null($tls) === false and is_null($tls->peerName)){
			$tls = $tls->withPeerName($host);
		}
		$portable = boolval(Loop::name() === 'Swoole' and ($tls?->requiresStream() or array_filter($this->proxies,static fn(Proxy $proxy) : bool => boolval($proxy->context()?->requiresStream()))));
		$addresses = array_slice($addresses,0,max(1,$this->maxAddresses));
		$failure = null;
		foreach($addresses as $index => $address){
			$this->stats['attempts']++;
			$socket = new StreamSocket(str_contains($address,chr(58)) ? AF_INET6 : AF_INET,SOCK_STREAM,SOL_TCP,$portable);
			try {
				if(is_null($this->bindTo) === false and $socket->bind($this->bindTo,0) === false){
					throw new ConnectError('Could not bind to '.$this->bindTo);
				}
				$left = $remaining();
				$share = $left > 0 ? max(0.05,$left / (count($addresses) - $index)) : -1;
				if($socket->connect($address,$endpoint[1],$share,$cancellation) === false){
					throw new ConnectError('Could not connect to '.$address.chr(58).$endpoint[1]);
				}
				$this->noDelay and $socket->setOption(TCP_NODELAY,1,SOL_TCP);
				$this->keepAlive and $socket->setOption(SO_KEEPALIVE,1);
				foreach($this->proxies as $position => $proxy){
					$next = $this->proxies[$position + 1] ?? null;
					$target = is_null($next) ? array($host,$port) : array($next->host,$next->port);
					if($proxy->needsRemoteDns() === false and filter_var($target[0],FILTER_VALIDATE_IP) === false){
						$target[0] = current($resolver->resolve($target[0],$proxy->scheme === 'socks4' ? AF_INET : $this->family,$cancellation));
					}
					$proxy->tunnel($socket,$target[0],$target[1],$remaining(),$cancellation);
				}
				if(is_null($tls) === false){
					$socket->setupTls($tls,false,$remaining(),$cancellation);
				}
				$this->stats['connected']++;
				return $socket;
			} catch(\Throwable $error){
				$socket->close();
				$failure = $error;
				if($cancellation?->isRequested() or cancellation()?->isRequested() or (is_null($deadline) === false and microtime(true) >= $deadline) or ($error instanceof ProxyError and $error->permanent)){
					break;
				}
			}
		}
		$this->stats['failed']++;
		if($failure instanceof ConnectError or $failure instanceof TimeoutError or $cancellation?->isRequested() or cancellation()?->isRequested()){
			throw $failure;
		}
		throw new ConnectError('Could not connect to '.$host.chr(58).$port.(is_null($failure) ? strval(null) : ' , '.$failure->getMessage()),0,$failure);
	}
	public function connectUnix(string $path,? TlsContext $tls = null,? Cancellation $cancellation = null,? float $timeout = null) : StreamSocket {
		$timeout ??= $this->timeout;
		$socket = new StreamSocket(AF_UNIX,SOCK_STREAM,0,Loop::name() === 'Swoole' and boolval($tls?->requiresStream()));
		try {
			$this->stats['attempts']++;
			if($socket->connect($path,0,$timeout,$cancellation) === false){
				throw new ConnectError('Could not connect to '.$path);
			}
			if(is_null($tls) === false){
				$socket->setupTls($tls,false,$timeout,$cancellation);
			}
			$this->stats['connected']++;
			return $socket;
		} catch(\Throwable $error){
			$this->stats['failed']++;
			$socket->close();
			throw $error;
		}
	}
	public function getProxies() : array {
		return $this->proxies;
	}
	public function getStats() : array {
		return $this->stats;
	}
}

?>