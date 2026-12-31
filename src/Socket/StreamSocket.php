<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Socket;

use Tak\Asyncio\Loop;

use Tak\Asyncio\TaskState;

use Tak\Asyncio\Cancellation;

use Tak\Asyncio\Errors\TimeoutError;

use Tak\Asyncio\Errors\CancelledError;

use Swoole\Coroutine\Socket;

use Swoole\Runtime;

use function Tak\Asyncio\watch;

class StreamSocket {
	private const int AGAIN = PHP_OS_FAMILY === 'Windows' ? SOCKET_EWOULDBLOCK : SOCKET_EAGAIN;

	protected object $socket;
	private mixed $resource = null;
	private array $pending = [];
	private bool $encrypted = false;
	private bool $closed = false;
	private int $domain = AF_INET;
	private int $received = 0;
	private int $sent = 0;
	private int $reads = 0;
	private int $writes = 0;
	private ? float $activity = null;

	public function __construct(int $domain = AF_INET,int $type = SOCK_STREAM,int $protocol = SOL_TCP,bool $portable = false){
		if(Loop::name() === 'Swoole' and $portable === false){
			try {
				$this->socket = new Socket($domain,$type,$protocol);
			} catch(\Throwable $error){
				throw new \RuntimeException('Could not create the socket , '.$error->getMessage(),0,$error);
			}
		} else {
			try {
				$socket = @socket_create($domain,$type,$protocol);
			} catch(\Throwable $error){
				throw new \RuntimeException('Could not create the socket , '.$error->getMessage(),0,$error);
			}
			if($socket === false){
				throw new \RuntimeException('Could not create the socket , '.socket_strerror(socket_last_error()));
			}
			@socket_set_nonblock($socket);
			$this->socket = $socket;
		}
		$this->domain = $domain;
	}
	public static function wrap(object $socket) : self {
		return new class($socket) extends StreamSocket {
			public function __construct(protected object $socket){
			}
		};
	}
	public function bind(string $address,int $port = 0) : bool {
		$this->check($address,$port);
		try {
			if($this->socket instanceof Socket){
				return $this->socket->bind($address,$port);
			} else {
				return @socket_bind($this->socket,$address,$port);
			}
		} catch(\Error){
			return false;
		}
	}
	public function listen(int $backlog = 128) : bool {
		try {
			if($this->socket instanceof Socket){
				return $this->socket->listen($backlog);
			} else {
				return @socket_listen($this->socket,$backlog);
			}
		} catch(\Error){
			return false;
		}
	}
	public function accept(float $timeout = -1,? Cancellation $cancellation = null) : object | false {
		if($this->closed){
			return false;
		} else if($this->socket instanceof Socket){
			$client = $this->guard(fn() : mixed => $this->socket->accept($this->limit($timeout)),SWOOLE_EVENT_READ,$cancellation);
		} else {
			socket_clear_error();
			while(($client = @socket_accept($this->socket)) === false){
				if(in_array(socket_last_error(),array(self::AGAIN,SOCKET_EWOULDBLOCK,SOCKET_EINTR,0))){
					socket_clear_error();
					$this->wait(true,$timeout,'Accepting connection timed out',$cancellation);
				} else {
					break;
				}
			}
			if($client instanceof \Socket){
				@socket_set_nonblock($client);
			}
		}
		return is_object($client) ? self::wrap($client) : false;
	}
	public function connect(string $host,int $port = 0,float $timeout = -1,? Cancellation $cancellation = null) : bool {
		$this->check($host,$port);
		if($this->closed){
			return false;
		} else if($this->socket instanceof Socket){
			return boolval($this->guard(fn() : mixed => $this->socket->connect($host,$port,$this->limit($timeout)),SWOOLE_EVENT_WRITE,$cancellation));
		} else if(@socket_connect($this->socket,$host,$port)){
			return true;
		} else if(in_array(socket_last_error($this->socket),PHP_OS_FAMILY === 'Windows' ? array(SOCKET_EWOULDBLOCK,SOCKET_EINPROGRESS,SOCKET_EALREADY) : array(SOCKET_EINPROGRESS,SOCKET_EALREADY))){
			$this->wait(false,$timeout,'Connection timed out',$cancellation);
			return $this->getOption(SO_ERROR) === 0;
		} else {
			return false;
		}
	}
	public function write(string $data,float $timeout = -1,int $flags = 0,? Cancellation $cancellation = null) : int | false {
		if($this->isClosed()){
			return false;
		}
		$total = strlen($data);
		$written = 0;
		if($this->socket instanceof Socket){
			$result = $this->guard(fn() : mixed => $this->socket->sendAll($data,$this->limit($timeout)),SWOOLE_EVENT_WRITE,$cancellation);
			$written = intval($result);
			if($written < $total and $this->socket->errCode === SOCKET_ETIMEDOUT){
				throw new TimeoutError('Operation timed out');
			}
		} else if($this->encrypted){
			$stream = $this->getResource();
			$deadline = $timeout > 0 ? microtime(true) + $timeout : null;
			while($written < $total){
				$result = @fwrite($stream,$written === 0 ? $data : substr($data,$written,1 << 18));
				if($result === false){
					break;
				} else if($result === 0){
					if(feof($stream)){
						break;
					}
					$this->stall(false,$this->remaining($deadline),'Writing to socket timed out',$cancellation);
				} else {
					$written += $result;
				}
			}
		} else {
			while($written < $total){
				$chunk = ($written === 0 and $total <= 1 << 18) ? $data : substr($data,$written,1 << 18);
				$result = @socket_send($this->socket,$chunk,strlen($chunk),$flags);
				if($result === false){
					if(in_array(socket_last_error($this->socket),array(self::AGAIN,SOCKET_EWOULDBLOCK,SOCKET_EINTR,SOCKET_ENOBUFS))){
						$this->wait(false,$timeout,'Writing to socket timed out',$cancellation);
					} else {
						break;
					}
				} else if($result === 0){
					break;
				} else {
					$written += $result;
				}
			}
		}
		$this->sent += $written;
		$this->writes++;
		return ($written > 0 or $total === 0) ? $written : false;
	}
	public function read(? int $length = null,float $timeout = -1,int $flags = 0,? Cancellation $cancellation = null) : string | false {
		if($this->isClosed()){
			return false;
		}
		$limit = is_null($length) ? (1 << 16) : max(1,min($length,1 << 16));
		if($this->socket instanceof Socket){
			$buffer = $this->guard(fn() : mixed => $this->socket->recv($limit,$this->limit($timeout)),SWOOLE_EVENT_READ,$cancellation);
			if(is_string($buffer) === false or $buffer === strval(null)){
				return false;
			}
		} else if($this->encrypted){
			$stream = $this->getResource();
			$deadline = $timeout > 0 ? microtime(true) + $timeout : null;
			while(($buffer = @fread($stream,$limit)) === strval(null)){
				if(feof($stream)){
					return false;
				}
				$this->stall(true,$this->remaining($deadline),'Reading from socket timed out',$cancellation);
			}
			if(is_string($buffer) === false){
				return false;
			}
		} else {
			$buffer = strval(null);
			while(($result = @socket_recv($this->socket,$buffer,$limit,is_null($length) ? 0 : $flags)) === false){
				if(in_array(socket_last_error($this->socket),array(self::AGAIN,SOCKET_EWOULDBLOCK,SOCKET_EINTR))){
					$this->wait(true,$timeout,'Reading from socket timed out',$cancellation);
				} else {
					return false;
				}
			}
			if($result === 0 or is_string($buffer) === false){
				return false;
			}
		}
		$this->received += strlen($buffer);
		$this->reads++;
		return $buffer;
	}
	public function sendTo(string $data,string $address,int $port = 0,float $timeout = -1,? Cancellation $cancellation = null) : int | false {
		if($this->closed){
			return false;
		} else if($this->socket instanceof Socket){
			$result = $this->guard(fn() : mixed => $this->socket->sendto($address,$port,$data),SWOOLE_EVENT_WRITE,$cancellation);
		} else {
			while(($result = @socket_sendto($this->socket,$data,strlen($data),0,$address,$port)) === false){
				if(in_array(socket_last_error($this->socket),array(self::AGAIN,SOCKET_EWOULDBLOCK,SOCKET_EINTR,SOCKET_ENOBUFS))){
					$this->wait(false,$timeout,'Sending the datagram timed out',$cancellation);
				} else {
					return false;
				}
			}
		}
		if(is_int($result)){
			$this->sent += $result;
			$this->writes++;
			return $result;
		} else {
			return false;
		}
	}
	public function receiveFrom(int $length = 65535,float $timeout = -1,? Cancellation $cancellation = null) : array | false {
		$address = null;
		$port = 0;
		if($this->closed){
			return false;
		} else if($this->socket instanceof Socket){
			$peer = null;
			$buffer = $this->guard(function() use($length,$timeout,& $peer) : mixed {
				return $this->socket->recvfrom($peer,$this->limit($timeout));
			},SWOOLE_EVENT_READ,$cancellation);
			if(is_string($buffer) === false){
				return false;
			}
			$address = $peer['address'] ?? null;
			$port = intval($peer['port'] ?? 0);
			$buffer = substr($buffer,0,$length);
		} else {
			$buffer = strval(null);
			while(($result = @socket_recvfrom($this->socket,$buffer,$length,0,$address,$port)) === false){
				if(in_array(socket_last_error($this->socket),array(self::AGAIN,SOCKET_EWOULDBLOCK,SOCKET_EINTR))){
					$this->wait(true,$timeout,'Receiving the datagram timed out',$cancellation);
				} else {
					return false;
				}
			}
			$buffer = strval($buffer);
		}
		$this->received += strlen($buffer);
		$this->reads++;
		return array($buffer,$address,intval($port));
	}
	public function isClosed() : bool {
		if($this->socket instanceof Socket){
			return $this->socket->isClosed();
		} else {
			try {
				return boolval($this->getOption(SO_ERROR) !== 0 || $this->getPeerName() === false);
			} catch(\Error){
				return true;
			}
		}
	}
	public function isOpen() : bool {
		if($this->socket instanceof Socket){
			return $this->socket->isClosed() === false;
		} else {
			try {
				return @socket_get_option($this->socket,SOL_SOCKET,SO_TYPE) !== false;
			} catch(\Error){
				return false;
			}
		}
	}
	public function checkLiveness() : bool {
		if($this->isClosed()){
			return false;
		}
		if($this->socket instanceof Socket){
			return $this->socket->checkLiveness();
		} else {
			$buffer = strval(null);
			$result = @socket_recv($this->socket,$buffer,1,defined('MSG_DONTWAIT') ? MSG_PEEK | MSG_DONTWAIT : MSG_PEEK);
			if($result === false){
				return in_array(socket_last_error($this->socket),array(self::AGAIN,SOCKET_EWOULDBLOCK));
			} else {
				return $result > 0;
			}
		}
	}
	public function shutdown(int $how = 1) : bool {
		try {
			if($this->socket instanceof Socket){
				return $this->socket->shutdown($how);
			} else if($this->encrypted and is_resource($this->resource)){
				return @stream_socket_shutdown($this->resource,$how);
			} else {
				return @socket_shutdown($this->socket,$how);
			}
		} catch(\Error){
			return false;
		}
	}
	public function close() : bool {
		$this->closed = true;
		if($this->socket instanceof Socket){
			static $placeholder = null;
			$socket = $this->socket;
			$bound = boolval($socket->getBoundCid(SWOOLE_EVENT_READ) > 0 or $socket->getBoundCid(SWOOLE_EVENT_WRITE) > 0);
			$result = $socket->close();
			if($socket->isClosed() === false){
				$socket->close();
			}
			if($bound){
				if(is_null($placeholder)){
					$placeholder = new Socket(AF_INET,SOCK_STREAM,SOL_TCP);
					$placeholder->close();
				}
				$this->socket = $placeholder;
			}
			return $result;
		} else {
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
		try {
			if($this->socket instanceof Socket){
				return $this->socket->getpeername();
			} else if(@socket_getpeername($this->socket,$address,$port)){
				return compact('address','port');
			} else {
				return false;
			}
		} catch(\Error){
			return false;
		}
	}
	public function getSockName() : array | false {
		try {
			if($this->socket instanceof Socket){
				return $this->socket->getsockname();
			} else if(@socket_getsockname($this->socket,$address,$port)){
				return compact('address','port');
			} else {
				return false;
			}
		} catch(\Error){
			return false;
		}
	}
	public function setOption(int $option,mixed $value,int $level = SOL_SOCKET) : bool {
		try {
			if($this->socket instanceof Socket){
				return $this->socket->setOption($level,$option,$value);
			} else {
				return @socket_set_option($this->socket,$level,$option,$value);
			}
		} catch(\Error){
			return false;
		}
	}
	public function getOption(int $option,int $level = SOL_SOCKET) : mixed {
		try {
			if($this->socket instanceof Socket){
				return $this->socket->getOption($level,$option);
			} else {
				return @socket_get_option($this->socket,$level,$option);
			}
		} catch(\Error){
			return false;
		}
	}
	public function setupTls(TlsContext $context,bool $server = false,float $timeout = -1,? Cancellation $cancellation = null) : bool {
		if($this->socket instanceof Socket){
			if($context->requiresStream($server)){
				throw new \LogicException('This TLS configuration needs a portable socket on the Swoole driver');
			}
			$this->socket->setProtocol(array('open_ssl'=>true) + $context->toSwooleConfig());
			$this->encrypted = boolval($this->guard(fn() : mixed => $this->socket->sslHandshake(),SWOOLE_EVENT_READ,$cancellation,$timeout));
			if($this->encrypted === false){
				throw new \RuntimeException('TLS handshake failed'.(empty($this->socket->errMsg) ? ' , the certificate could not be verified or the peer closed the connection' : ' , '.$this->socket->errMsg));
			}
			return true;
		} else {
			$stream = $this->getResource();
			@stream_context_set_options($stream,$context->toStreamContext($server));
			$method = $context->getCryptoMethod($server);
			$deadline = $timeout > 0 ? microtime(true) + $timeout : null;
			error_clear_last();
			while(($result = @stream_socket_enable_crypto($stream,true,$method)) === 0){
				$this->stall(true,$this->remaining($deadline,'TLS handshake timed out'),'TLS handshake timed out',$cancellation,true);
				error_clear_last();
			}
			$this->encrypted = boolval($result);
			if($result === false){
				$error = strval(error_get_last()['message'] ?? 'the peer closed the connection');
				throw new \RuntimeException('TLS handshake failed , '.trim(strval(preg_replace('~^stream_socket_enable_crypto\(\)\s*:\s*~',strval(null),$error))));
			}
			return true;
		}
	}
	public function isEncrypted() : bool {
		return $this->encrypted;
	}
	public function isPortable() : bool {
		return $this->socket instanceof Socket === false;
	}
	public function getTlsInfo() : ? array {
		if($this->encrypted === false){
			return null;
		} else if($this->socket instanceof Socket){
			return array('protocol'=>null,'cipher'=>null,'alpn'=>null,'certificate'=>null);
		} else {
			$stream = $this->getResource();
			$crypto = stream_get_meta_data($stream)['crypto'] ?? array();
			$certificate = stream_context_get_options($stream)['ssl']['peer_certificate'] ?? null;
			$details = null;
			if(is_object($certificate)){
				$parsed = openssl_x509_parse($certificate) ?: array();
				$details = array(
					'subject'=>$parsed['subject'] ?? array(),
					'issuer'=>$parsed['issuer'] ?? array(),
					'validFrom'=>$parsed['validFrom_time_t'] ?? null,
					'validTo'=>$parsed['validTo_time_t'] ?? null,
					'names'=>array_values(array_filter(array_map(static fn(string $name) : ? string => str_starts_with(trim($name),'DNS:') ? substr(trim($name),4) : null,explode(chr(44),strval($parsed['extensions']['subjectAltName'] ?? null))))),
					'fingerprint'=>openssl_x509_fingerprint($certificate,'sha256') ?: null
				);
			}
			return array(
				'protocol'=>$crypto['protocol'] ?? null,
				'cipher'=>$crypto['cipher_name'] ?? null,
				'alpn'=>$crypto['alpn_protocol'] ?? null,
				'certificate'=>$details
			);
		}
	}
	public function getAlpnProtocol() : ? string {
		if($this->encrypted and $this->socket instanceof Socket === false){
			return stream_get_meta_data($this->getResource())['crypto']['alpn_protocol'] ?? null;
		} else {
			return null;
		}
	}
	public function getStats() : array {
		return array(
			'received'=>$this->received,
			'sent'=>$this->sent,
			'reads'=>$this->reads,
			'writes'=>$this->writes,
			'encrypted'=>$this->encrypted,
			'portable'=>$this->isPortable(),
			'activity'=>$this->activity
		);
	}
	public function getResource() : mixed {
		if(is_resource($this->resource) === false){
			if($this->socket instanceof Socket){
				throw new \RuntimeException('A native Swoole socket has no stream resource');
			}
			$hooks = Loop::name() === 'Swoole' ? Runtime::getHookFlags() : 0;
			try {
				$hooks === 0 || Runtime::setHookFlags(0);
				$this->resource = @socket_export_stream($this->socket);
			} finally {
				$hooks === 0 || Runtime::setHookFlags($hooks);
			}
			if($this->resource){
				@stream_set_blocking($this->resource,false);
				@stream_set_read_buffer($this->resource,0);
				@stream_set_write_buffer($this->resource,0);
			} else {
				throw new \RuntimeException('socket_export_stream() failed');
			}
		}
		return $this->resource;
	}
	private function guard(\Closure $operation,int $event,? Cancellation $cancellation,float $timeout = -1) : mixed {
		$cancellation = TaskState::cancellation($cancellation);
		if(is_null($cancellation) and $timeout <= 0){
			$result = $operation();
		} else {
			$cancellation?->throwIfCancelled();
			$failure = null;
			$socket = $this->socket;
			$id = $cancellation?->subscribe(static function(? \Throwable $exception = null) use(& $failure,$socket,$event) : void {
				$failure ??= $exception ?? CancelledError::class;
				$socket->cancel($event);
			});
			$timer = $timeout > 0 ? Loop::delay($timeout,static function() use(& $failure,$socket,$event) : void {
				$failure ??= TimeoutError::class;
				$socket->cancel($event);
			}) : null;
			try {
				$result = $operation();
			} finally {
				$cancellation?->unsubscribe($id);
				is_null($timer) || Loop::cancel($timer);
			}
			if(is_null($failure) === false){
				throw match($failure){
					CancelledError::class => new CancelledError('The socket operation was cancelled'),
					TimeoutError::class => new TimeoutError('Operation timed out'),
					default => $failure
				};
			}
		}
		if($result === false and $this->socket->errCode === SOCKET_ETIMEDOUT){
			throw new TimeoutError('Operation timed out');
		}
		$this->activity = microtime(true);
		return $result;
	}
	private function limit(float $timeout) : float {
		return $timeout > 0 ? $timeout : -1;
	}
	private function remaining(? float $deadline,string $message = 'Operation timed out') : float {
		if(is_null($deadline)){
			return -1;
		}
		$left = $deadline - microtime(true);
		return $left > 0 ? $left : throw new TimeoutError($message);
	}
	private function stall(bool $readable,float $timeout,string $message,? Cancellation $cancellation,bool $handshake = false) : void {
		$read = null;
		$write = array($this->socket);
		$except = null;
		$blocked = @socket_select($read,$write,$except,0,0) === 0;
		if($readable and $handshake === false){
			$this->wait(true,$timeout,$message,$cancellation,$blocked ? 0.05 : 0);
		} else if($blocked){
			$this->wait(false,$timeout,$message,$cancellation);
		} else {
			$this->wait(true,$timeout,$message,$cancellation,$handshake ? 0.25 : 0.05);
		}
	}
	private function wait(bool $readable,float $timeout,string $message,? Cancellation $cancellation = null,float $poll = 0) : void {
		try {
			watch($this->getResource(),$readable,$this->pending,$timeout,$cancellation,$message,$poll);
		} finally {
			$this->activity = microtime(true);
		}
	}
	private function check(string $ip,int $port) : void {
		if($this->domain !== AF_UNIX){
			if(filter_var($ip,FILTER_VALIDATE_IP) === false){
				throw new \InvalidArgumentException('Invalid IP !');
			}
			$options = ['options'=>['min_range'=>0,'max_range'=>65535]];
			if(filter_var($port,FILTER_VALIDATE_INT,$options) === false){
				throw new \InvalidArgumentException('Invalid PORT !');
			}
		}
	}
	public function __destruct(){
		if($this->isOpen()){
			$this->close();
		}
	}
}

?>