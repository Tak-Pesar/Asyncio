<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Socket;

use Tak\Asyncio\Loop;

use Tak\Asyncio\TimeoutCancellation;

use Swoole\Coroutine\Socket;

class StreamSocket {
	protected object $socket;
	private mixed $resource = null;
	private array $pending = [];
	private bool $encrypted = false;
	private int $domain = AF_INET;

	public function __construct(int $domain = AF_INET,int $type = SOCK_STREAM,int $protocol = SOL_TCP){
		$this->domain = $domain;
		switch(Loop::name()){
			case 'Swoole':
				$this->socket = new Socket($domain,$type,$protocol);
				break;
			case 'Revolt':
				$this->socket = @socket_create($domain,$type,$protocol);
				@socket_set_nonblock($this->socket);
				break;
		}
	}
	public function bind(string $address,int $port) : bool {
		$this->check($address,$port);
		return match(Loop::name()){
			'Swoole' => $this->socket->bind($address,$port),
			'Revolt' => @socket_bind($this->socket,$address,$port)
		};
	}
	public function listen(int $backlog) : bool {
		return match(Loop::name()){
			'Swoole' => $this->socket->listen($backlog),
			'Revolt' => @socket_listen($this->socket,$backlog)
		};
	}
	public function accept(float $timeout = -1) : object | false {
		switch(Loop::name()){
			case 'Swoole':
				$client = $this->socket->accept($timeout);
				break;
			case 'Revolt':
				$client = @socket_accept($this->socket);
				if($client === false and in_array(socket_last_error(),array(SOCKET_EAGAIN,SOCKET_EWOULDBLOCK))){
					$cancellation = $timeout > 0 ? new TimeoutCancellation($timeout) : null;
					$cancellation?->throwIfCancelled();
					$suspension = Loop::getSuspension();
					$id = Loop::onReadable($this->getResource(),function(string $id) use($suspension) : void {
						Loop::cancel($id);
						$suspension->resume(@socket_accept($this->socket));
					});
					$this->pending[$id] = static function(? \Throwable $exception = null) use($suspension,$id) : void {
						Loop::cancel($id);
						$suspension->throw(is_null($exception) ? new \LogicException('Accepting connection timed out') : $exception);
					};
					$cancel = $cancellation?->subscribe($this->pending[$id]);
					try {
						$client = $suspension->suspend();
					} finally {
						unset($this->pending[$id]);
						$cancellation?->unsubscribe($cancel);
					}
				}
				if($client instanceof \Socket){
					@socket_set_nonblock($client);
				}
				break;
		}
		return is_object($client) ? new class($client) extends StreamSocket {
			public function __construct(protected object $socket){
			}
		} : false;
	}
	public function connect(string $host,int $port,float $timeout = -1) : bool {
		$this->check($host,$port);
		switch(Loop::name()){
			case 'Swoole':
				return $this->socket->connect($host,$port,$timeout);
			case 'Revolt':
				if(@socket_connect($this->socket,$host,$port)){
					return true;
				} else {
					if(in_array(socket_last_error($this->socket),array(SOCKET_EINPROGRESS,SOCKET_EALREADY))){
						$cancellation = $timeout > 0 ? new TimeoutCancellation($timeout) : null;
						$cancellation?->throwIfCancelled();
						$suspension = Loop::getSuspension();
						$id = Loop::onWritable($this->getResource(),function(string $id) use($suspension) : void {
							Loop::cancel($id);
							$suspension->resume($this->getOption(SO_ERROR) === 0);
						});
						$this->pending[$id] = static function(? \Throwable $exception = null) use($suspension,$id) : void {
							Loop::cancel($id);
							$suspension->throw(is_null($exception) ? new \LogicException('Connection timed out') : $exception);
						};
						$cancel = $cancellation?->subscribe($this->pending[$id]);
						try {
							return $suspension->suspend();
						} finally {
							unset($this->pending[$id]);
							$cancellation?->unsubscribe($cancel);
						}
					} else {
						return false;
					}
				}
		}
	}
	public function write(string $data,float $timeout = -1,int $flags = 0) : int | false {
		if($this->isClosed() === false){
			switch(Loop::name()){
				case 'Swoole':
					return $this->socket->sendAll($data,$timeout);
				case 'Revolt':
					$bytesWritten = 0;
					$totalBytes = strlen($data);
					if($this->encrypted){
						$stream = $this->getResource();
						while($bytesWritten < $totalBytes){
							$result = @fwrite($stream,substr($data,$bytesWritten));
							if($result === false){
								return $bytesWritten > 0 ? $bytesWritten : false;
							} else if($result === 0){
								$this->wait(false,$timeout,'Writing to socket timed out');
							} else {
								$bytesWritten += $result;
							}
						}
						return $bytesWritten;
					}
					while($bytesWritten < $totalBytes){
						$chunk = substr($data,$bytesWritten);
						$result = @socket_send($this->socket,$chunk,strlen($chunk),$flags);
						if($result === false){
							if(in_array(socket_last_error($this->socket),array(SOCKET_EAGAIN,SOCKET_EWOULDBLOCK))){
								$cancellation = $timeout > 0 ? new TimeoutCancellation($timeout) : null;
								$cancellation?->throwIfCancelled();
								$suspension = Loop::getSuspension();
								$id = Loop::onWritable($this->getResource(),function(string $id) use($suspension) : void {
									Loop::cancel($id);
									$suspension->resume(true);
								});
								$this->pending[$id] = static function(? \Throwable $exception = null) use($suspension,$id) : void {
									Loop::cancel($id);
									$suspension->throw(is_null($exception) ? new \LogicException('Writing to socket timed out') : $exception);
								};
								$cancel = $cancellation?->subscribe($this->pending[$id]);
								try {
									if($suspension->suspend() === false){
										return $bytesWritten > 0 ? $bytesWritten : false;
									}
								} finally {
									unset($this->pending[$id]);
									$cancellation?->unsubscribe($cancel);
								}
								continue;
							}
							return $bytesWritten > 0 ? $bytesWritten : false;
						} else if($result === 0){
							return $bytesWritten > 0 ? $bytesWritten : false;
						} else {
							$bytesWritten += $result;
						}
					}
					return $bytesWritten;
			}
		} else {
			return false;
		}
	}
	public function read(? int $length = null,float $timeout = -1,int $flags = 0) : string | false {
		if($this->isClosed() === false){
			switch(Loop::name()){
				case 'Swoole':
					return is_null($length) ? $this->socket->recv(1 << 16,$timeout) : $this->socket->recvAll($length,$timeout);
				case 'Revolt':
					if($this->encrypted){
						$stream = $this->getResource();
						while(($buffer = @fread($stream,is_null($length) ? (1 << 16) : min($length,1 << 16))) === strval(null)){
							if(feof($stream)){
								return false;
							}
							$this->wait(true,$timeout,'Reading from socket timed out');
						}
						return is_string($buffer) ? $buffer : false;
					}
					$buffer = strval(null);
					$result = @socket_recv($this->socket,$buffer,is_null($length) ? (1 << 16) : min($length,1 << 16),is_null($length) ? 0 : $flags);
					if($result === false and in_array(socket_last_error($this->socket),array(SOCKET_EAGAIN,SOCKET_EWOULDBLOCK))){
						$cancellation = $timeout > 0 ? new TimeoutCancellation($timeout) : null;
						$cancellation?->throwIfCancelled();
						$suspension = Loop::getSuspension();
						$id = Loop::onReadable($this->getResource(),function(string $id) use($suspension,&$buffer,$length,$flags) : void {
							Loop::cancel($id);
							$result = @socket_recv($this->socket,$buffer,is_null($length) ? (1 << 16) : min($length,1 << 16),is_null($length) ? 0 : $flags);
							$suspension->resume($result);
						});
						$this->pending[$id] = static function(? \Throwable $exception = null) use($suspension,$id) : void {
							Loop::cancel($id);
							$suspension->throw(is_null($exception) ? new \LogicException('Reading from socket timed out') : $exception);
						};
						$cancel = $cancellation?->subscribe($this->pending[$id]);
						try {
							$result = $suspension->suspend();
						} finally {
							unset($this->pending[$id]);
							$cancellation?->unsubscribe($cancel);
						}
					}
					return $result ? $buffer : false;
			}
		} else {
			return false;
		}
	}
	public function isClosed() : bool {
		switch(Loop::name()){
			case 'Swoole':
				return $this->socket->isClosed();
			case 'Revolt':
				try {
					return boolval($this->getOption(SO_ERROR) !== 0 || $this->getPeerName() === false);
				} catch(\Error){
					return true;
				}
		}
	}
	public function checkLiveness() : bool {
		if($this->isClosed()){
			return false;
		}
		switch(Loop::name()){
			case 'Swoole':
				return $this->socket->checkLiveness();
			case 'Revolt':
				$buffer = strval(null);
				$result = @socket_recv($this->socket,$buffer,1,MSG_PEEK | MSG_DONTWAIT);
				if($result === false){
					return in_array(socket_last_error($this->socket),array(SOCKET_EAGAIN,SOCKET_EWOULDBLOCK));
				} else {
					return $result > 0;
				}
		}
	}
	public function close() : bool {
		switch(Loop::name()){
			case 'Swoole':
				return $this->socket->close();
			case 'Revolt':
				try {
					$pending = $this->pending;
					$this->pending = [];
					array_map(static fn(\Closure $callback) : mixed => $callback(new \RuntimeException('The socket was closed')),$pending);
					@socket_close($this->socket);
					if(is_resource($this->resource)){
						@fclose($this->resource);
					}
					$this->resource = null;
					$this->pending = [];
					return true;
				} catch(\Error){
					return false;
				}
		}
	}
	public function getPeerName() : array | false {
		switch(Loop::name()){
			case 'Swoole':
				return $this->socket->getpeername();
			case 'Revolt':
				if(@socket_getpeername($this->socket,$address,$port)){
					return compact('address','port');
				} else {
					return false;
				}
		}
	}
	public function getSockName() : array | false {
		switch(Loop::name()){
			case 'Swoole':
				return $this->socket->getsockname();
			case 'Revolt':
				if(@socket_getsockname($this->socket,$address,$port)){
					return compact('address','port');
				} else {
					return false;
				}
		}
	}
	public function setOption(int $option,mixed $value,int $level = SOL_SOCKET) : bool {
		return match(Loop::name()){
			'Swoole' => $this->socket->setOption($level,$option,$value),
			'Revolt' => @socket_set_option($this->socket,$level,$option,$value)
		};
	}
	public function getOption(int $option,int $level = SOL_SOCKET) : mixed {
		return match(Loop::name()){
			'Swoole' => $this->socket->getOption($level,$option),
			'Revolt' => @socket_get_option($this->socket,$level,$option)
		};
	}
	public function setupTls(TlsContext $context) : bool {
		switch(Loop::name()){
			case 'Swoole':
				$this->socket->setProtocol($context->toSwooleConfig());
				return $this->socket->sslHandshake();
			case 'Revolt':
				$stream = $this->getResource();
				@stream_context_set_options($stream,$context->toStreamContext());
				while(($result = @stream_socket_enable_crypto($stream,true,STREAM_CRYPTO_METHOD_TLS_CLIENT)) === 0){
					$this->wait(true,-1,'TLS handshake was interrupted');
				}
				$this->encrypted = boolval($result);
				return boolval($result);
		}
	}
	public function getResource() : mixed {
		if(is_resource($this->resource) === false){
			if($this->resource = @socket_export_stream($this->socket)){
				@stream_set_blocking($this->resource,false);
			} else {
				throw new \RuntimeException('socket_export_stream() failed');
			}
		}
		return $this->resource;
	}
	private function wait(bool $readable,float $timeout,string $message) : void {
		$cancellation = $timeout > 0 ? new TimeoutCancellation($timeout) : null;
		$cancellation?->throwIfCancelled();
		$suspension = Loop::getSuspension();
		$callback = static function(string $id) use($suspension) : void {
			Loop::cancel($id);
			$suspension->resume();
		};
		$id = $readable ? Loop::onReadable($this->getResource(),$callback) : Loop::onWritable($this->getResource(),$callback);
		$this->pending[$id] = static function(? \Throwable $exception = null) use($suspension,$id,$message) : void {
			Loop::cancel($id);
			$suspension->throw(is_null($exception) ? new \LogicException($message) : $exception);
		};
		$cancel = $cancellation?->subscribe($this->pending[$id]);
		try {
			$suspension->suspend();
		} finally {
			unset($this->pending[$id]);
			$cancellation?->unsubscribe($cancel);
		}
	}
	private function check(string $ip,int $port) : void {
		if($this->domain === AF_UNIX){
			return;
		}
		if(filter_var($ip,FILTER_VALIDATE_IP) === false){
			throw new \InvalidArgumentException('Invalid IP !');
		}
		$options = ['options'=>['min_range'=>0,'max_range'=>65535]];
		if(filter_var($port,FILTER_VALIDATE_INT,$options) === false){
			throw new \InvalidArgumentException('Invalid PORT !');
		}
	}
	public function __destruct(){
		if($this->isClosed() === false){
			$this->close();
		}
	}
}

?>