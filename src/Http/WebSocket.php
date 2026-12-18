<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Http;

use Tak\Asyncio\Cancellation;

use Tak\Asyncio\Sync\Waiters;

use Tak\Asyncio\Socket\Connection;

use Tak\Asyncio\Errors\ClosedError;

final class WebSocket implements \IteratorAggregate {
	private const string GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

	private bool $closed = false;
	private bool $closing = false;
	private bool $binary = false;
	private ? int $code = null;
	private string $reason = '';
	private array $pings = array();
	private array $stats = array('messagesIn'=>0,'messagesOut'=>0,'bytesIn'=>0,'bytesOut'=>0);

	public function __construct(private readonly Connection $connection,private readonly bool $client,public readonly ? string $protocol = null,private readonly int $maxMessageSize = 1 << 24,private ? \Closure $release = null){
	}
	public static function accept(string $key) : string {
		return base64_encode(sha1($key.self::GUID,true));
	}
	public static function upgrade(Request $request,callable $handler,array $protocols = array(),? array $origins = null,int $maxMessageSize = 1 << 24) : Response {
		$headers = $request->getHeaders();
		$key = strval($headers->first('sec-websocket-key'));
		if($request->getMethod() !== 'GET' or $request->version === '1.0' or $headers->contains('upgrade','websocket') === false or $headers->contains('connection','upgrade') === false or strlen(strval(base64_decode($key,true))) !== 16){
			return Response::text('A WebSocket handshake was expected',$request->version === '2' ? 505 : 400);
		} else if($headers->first('sec-websocket-version') !== '13'){
			return Response::text('Unsupported WebSocket version',426,array('sec-websocket-version'=>'13'));
		} else if(is_null($origins) === false and in_array(strtolower(strval($headers->first('origin'))),array_map(strtolower(...),$origins),true) === false){
			return Response::text('The origin is not allowed',403);
		}
		$offered = $headers->tokens('sec-websocket-protocol');
		$protocol = current(array_filter($protocols,static fn(string $name) : bool => in_array(strtolower($name),$offered,true))) ?: null;
		$response = new Response(101,array('upgrade'=>'websocket','sec-websocket-accept'=>self::accept($key)));
		is_null($protocol) || $response->setHeader('sec-websocket-protocol',$protocol);
		$response->upgrade = static function(Connection $connection) use($handler,$request,$protocol,$maxMessageSize) : void {
			$connection->timeout = -1;
			$socket = new self($connection,false,$protocol,$maxMessageSize);
			try {
				$handler($socket,$request);
			} finally {
				$socket->close();
			}
		};
		return $response;
	}
	private function frame(int $opcode,string $payload,bool $final = true) : string {
		$length = strlen($payload);
		$head = chr(($final ? 0x80 : 0) | $opcode);
		$mask = $this->client ? 0x80 : 0;
		if($length < 126){
			$head .= chr($mask | $length);
		} else if($length < 65536){
			$head .= chr($mask | 126).pack('n',$length);
		} else {
			$head .= chr($mask | 127).pack('J',$length);
		}
		if($this->client){
			$key = random_bytes(4);
			return $head.$key.($payload ^ str_pad(strval(null),$length,$key));
		}
		return $head.$payload;
	}
	public function send(string $data,bool $binary = false,int $fragment = 0) : void {
		if($this->closed or $this->closing){
			throw new ClosedError('The WebSocket is closed');
		}
		$this->stats['messagesOut']++;
		$this->stats['bytesOut'] += strlen($data);
		if($fragment > 0 and strlen($data) > $fragment){
			$parts = str_split($data,$fragment);
			$frames = strval(null);
			foreach($parts as $index => $part){
				$frames .= $this->frame($index === 0 ? ($binary ? 0x2 : 0x1) : 0x0,$part,$index === count($parts) - 1);
			}
			$this->connection->write($frames);
		} else {
			$this->connection->write($this->frame($binary ? 0x2 : 0x1,$data));
		}
	}
	public function sendJson(mixed $data) : void {
		$this->send(json_encode($data,JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE));
	}
	public function ping(string $payload = '',float $timeout = 10) : float {
		if(strlen($payload) > 125){
			throw new \InvalidArgumentException('The payload of a ping can not be longer than 125 bytes');
		}
		$started = microtime(true);
		$waiters = $this->pings[$payload] ??= new Waiters;
		$this->connection->write($this->frame(0x9,$payload));
		if($waiters->wait($timeout) !== true){
			throw new ClosedError('The WebSocket was closed before the pong arrived');
		}
		return microtime(true) - $started;
	}
	public function receive(float $timeout = -1,? Cancellation $cancellation = null) : ? string {
		$message = null;
		$opcode = 0;
		while($this->closed === false){
			try {
				$head = $this->connection->read(2,$timeout,$cancellation);
				$first = ord($head[0]);
				$second = ord($head[1]);
				$length = $second & 0x7f;
				$type = $first & 0x0f;
				if($first & 0x70){
					throw $this->violation(1002,'Reserved bits are set');
				} else if(boolval($second & 0x80) === $this->client){
					throw $this->violation(1002,$this->client ? 'A server frame is masked' : 'A client frame is not masked');
				} else if($type >= 0x8 and ($length > 125 or ($first & 0x80) === 0)){
					throw $this->violation(1002,'Invalid control frame');
				}
				if($length === 126){
					$length = unpack('n',$this->connection->read(2,$timeout,$cancellation))[1];
				} else if($length === 127){
					$length = unpack('J',$this->connection->read(8,$timeout,$cancellation))[1];
				}
				if($length < 0 or $length + strlen(strval($message)) > $this->maxMessageSize){
					throw $this->violation(1009,'The message is larger than the limit of '.$this->maxMessageSize.' bytes');
				}
				$key = ($second & 0x80) ? $this->connection->read(4,$timeout,$cancellation) : null;
				$payload = $length > 0 ? $this->connection->read($length,$timeout,$cancellation) : strval(null);
				if(is_null($key) === false and $length > 0){
					$payload ^= str_pad(strval(null),$length,$key);
				}
			} catch(ClosedError $error){
				$this->finish(1006,'The connection was closed without a close frame');
				return null;
			}
			switch($type){
				case 0x0:
					if(is_null($message)){
						throw $this->violation(1002,'An unexpected continuation frame was received');
					}
					$message .= $payload;
					break;
				case 0x1:
				case 0x2:
					if(is_null($message) === false){
						throw $this->violation(1002,'A new message started inside a fragmented message');
					}
					$message = $payload;
					$opcode = $type;
					break;
				case 0x8:
					$code = $length >= 2 ? unpack('n',$payload)[1] : 1005;
					$reason = strval(substr($payload,2));
					if($length === 1 or ($length >= 2 and ($code < 1000 or in_array($code,array(1004,1005,1006,1015),true) or ($code > 1013 and $code < 3000) or $code > 4999)) or preg_match('//u',$reason) !== 1){
						throw $this->violation(1002,'Invalid close frame');
					}
					if($this->closing === false){
						try {
							$this->connection->write($this->frame(0x8,$length >= 2 ? pack('n',$code) : strval(null)));
						} catch(\Throwable){
						}
					}
					$this->finish($code,$reason);
					return null;
				case 0x9:
					$this->connection->write($this->frame(0xA,$payload));
					continue 2;
				case 0xA:
					$waiters = $this->pings[$payload] ?? null;
					unset($this->pings[$payload]);
					$waiters?->wakeAll(true);
					continue 2;
				default:
					throw $this->violation(1002,'Unknown opcode');
			}
			if($first & 0x80){
				if($opcode === 0x1 and preg_match('//u',$message) !== 1){
					throw $this->violation(1007,'A text message is not valid UTF-8');
				}
				$this->binary = $opcode === 0x2;
				$this->stats['messagesIn']++;
				$this->stats['bytesIn'] += strlen($message);
				return $message;
			}
		}
		return null;
	}
	private function violation(int $code,string $reason) : HttpError {
		try {
			$this->connection->write($this->frame(0x8,pack('n',$code).$reason));
		} catch(\Throwable){
		}
		$this->finish($code,$reason,true);
		return new HttpError('WebSocket protocol error , '.$reason,$code);
	}
	private function finish(int $code,string $reason,bool $linger = false) : void {
		if($this->closed === false){
			$this->closed = true;
			if(is_null($this->code)){
				$this->code = $code;
				$this->reason = $reason;
			}
			foreach($this->pings as $waiters){
				$waiters->wakeAll(false);
			}
			$this->pings = array();
			$linger ? $this->connection->linger() : $this->connection->close();
			if(is_null($this->release) === false){
				$release = $this->release;
				$this->release = null;
				$release();
			}
		}
	}
	public function close(int $code = 1000,string $reason = '',float $timeout = 2) : void {
		if($this->closed or $this->closing){
			return;
		}
		$this->closing = true;
		$this->code = $code;
		$this->reason = $reason;
		try {
			$this->connection->write($this->frame(0x8,pack('n',$code).substr($reason,0,123)));
			while($this->closed === false and is_null($this->receive($timeout)) === false){
				continue;
			}
		} catch(\Throwable){
		}
		$this->finish($code,$reason);
	}
	public function getIterator() : \Generator {
		while(is_null($message = $this->receive()) === false){
			yield $message;
		}
	}
	public function isBinary() : bool {
		return $this->binary;
	}
	public function isClosed() : bool {
		return $this->closed;
	}
	public function getCloseCode() : ? int {
		return $this->code;
	}
	public function getCloseReason() : string {
		return $this->reason;
	}
	public function getConnection() : Connection {
		return $this->connection;
	}
	public function getStats() : array {
		return $this->stats;
	}
	public function __destruct(){
		$this->finish(1006,strval(null));
	}
}

?>