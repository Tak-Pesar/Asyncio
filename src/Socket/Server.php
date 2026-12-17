<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Socket;

use Tak\Asyncio\Loop;

use Tak\Asyncio\Task;

use Tak\Asyncio\TaskGroup;

use Tak\Asyncio\FailurePolicy;

use Tak\Asyncio\Sync\Semaphore;

use function Tak\Asyncio\delay;

use function Tak\Asyncio\spawn;

final class Server {
	private TaskGroup $connections;
	private ? Semaphore $limit;
	private ? Task $acceptor = null;
	private bool $closing = false;
	private array $stats = array('accepted'=>0,'failed'=>0,'active'=>0,'peak'=>0);

	public function __construct(private readonly StreamSocket $socket,private readonly ? TlsContext $tls = null,int $maxConnections = 0,private readonly float $handshakeTimeout = 10,private readonly ? string $path = null){
		$this->connections = new TaskGroup(FailurePolicy::Ignore);
		$this->limit = $maxConnections > 0 ? new Semaphore($maxConnections) : null;
	}
	public static function listen(string $address,int $port,? TlsContext $tls = null,int $backlog = 511,int $maxConnections = 0,bool $reusePort = false,float $handshakeTimeout = 10,bool $portable = false) : self {
		$socket = new StreamSocket(str_contains($address,chr(58)) ? AF_INET6 : AF_INET,SOCK_STREAM,SOL_TCP,(is_null($tls) === false or $portable));
		PHP_OS_FAMILY === 'Windows' or $socket->setOption(SO_REUSEADDR,1);
		if($reusePort and defined('SO_REUSEPORT')){
			$socket->setOption(SO_REUSEPORT,1);
		}
		if($socket->bind($address,$port) === false or $socket->listen($backlog) === false){
			$socket->close();
			throw new \RuntimeException('Could not listen on '.$address.chr(58).$port);
		}
		return new self($socket,$tls,$maxConnections,$handshakeTimeout);
	}
	public static function unix(string $path,? TlsContext $tls = null,int $backlog = 511,int $maxConnections = 0,float $handshakeTimeout = 10,bool $portable = false) : self {
		if(file_exists($path) and @filetype($path) === 'socket'){
			@unlink($path);
		}
		$socket = new StreamSocket(AF_UNIX,SOCK_STREAM,0,(is_null($tls) === false or $portable));
		if($socket->bind($path,0) === false or $socket->listen($backlog) === false){
			$socket->close();
			throw new \RuntimeException('Could not listen on '.$path);
		}
		return new self($socket,$tls,$maxConnections,$handshakeTimeout,$path);
	}
	public function serve(callable $handler) : void {
		$pause = 0.005;
		while($this->closing === false){
			$lock = $this->limit?->acquire();
			try {
				$client = $this->socket->accept();
			} catch(\Throwable $error){
				$lock?->release();
				if($this->closing or $this->socket->isOpen() === false){
					break;
				}
				throw $error;
			}
			if($client === false){
				$lock?->release();
				if($this->closing or $this->socket->isOpen() === false){
					break;
				}
				$this->stats['failed']++;
				delay($pause);
				$pause = min(1.0,$pause * 2);
				continue;
			}
			$pause = 0.005;
			$this->stats['accepted']++;
			$this->stats['peak'] = max($this->stats['peak'],++$this->stats['active']);
			$this->connections->spawn(function() use($client,$handler,$lock) : void {
				try {
					if(is_null($this->tls) === false){
						$client->setupTls($this->tls,true,$this->handshakeTimeout);
					}
					$handler($client,$this);
				} catch(\Throwable){
					$this->stats['failed']++;
				} finally {
					$this->stats['active']--;
					$client->close();
					$lock?->release();
				}
			});
		}
	}
	public function start(callable $handler) : Task {
		return $this->acceptor = spawn($this->serve(...),$handler);
	}
	public function close(float $grace = 0) : void {
		if($this->closing === false){
			$this->closing = true;
			$this->socket->close();
			if(is_null($this->path) === false){
				@unlink($this->path);
			}
			$this->acceptor?->cancel();
			$this->connections->shutdown($grace);
		}
	}
	public function isClosed() : bool {
		return $this->closing;
	}
	public function getSocket() : StreamSocket {
		return $this->socket;
	}
	public function getAddress() : array | false {
		return $this->socket->getSockName();
	}
	public function getPort() : int {
		return intval($this->socket->getSockName()['port'] ?? 0);
	}
	public function getConnectionCount() : int {
		return $this->stats['active'];
	}
	public function getStats() : array {
		return $this->stats;
	}
	public function __destruct(){
		if($this->closing === false){
			$this->closing = true;
			$this->socket->close();
			$this->connections->cancel();
		}
	}
}

?>