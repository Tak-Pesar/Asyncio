<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Http;

use Tak\Asyncio\Loop;

use Tak\Asyncio\Task;

use Tak\Asyncio\Cancellation;

use Tak\Asyncio\Sync\Waiters;

use Tak\Asyncio\Socket\Connection;

use Tak\Asyncio\Errors\ClosedError;

use Tak\Asyncio\Errors\TimeoutError;

use Tak\Asyncio\Errors\CancelledError;

use function Tak\Asyncio\async;

use function Tak\Asyncio\spawn;

final class Http2 {
	public const string PREFACE = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
	public const int NO_ERROR = 0x0;
	public const int PROTOCOL_ERROR = 0x1;
	public const int INTERNAL_ERROR = 0x2;
	public const int FLOW_CONTROL_ERROR = 0x3;
	public const int STREAM_CLOSED = 0x5;
	public const int FRAME_SIZE_ERROR = 0x6;
	public const int REFUSED_STREAM = 0x7;
	public const int CANCEL = 0x8;
	public const int COMPRESSION_ERROR = 0x9;
	public const int ENHANCE_YOUR_CALM = 0xb;

	private const int DATA = 0;
	private const int HEADERS = 1;
	private const int PRIORITY = 2;
	private const int RST_STREAM = 3;
	private const int SETTINGS = 4;
	private const int PUSH_PROMISE = 5;
	private const int PING = 6;
	private const int GOAWAY = 7;
	private const int WINDOW_UPDATE = 8;
	private const int CONTINUATION = 9;
	private const int FRAME = 16384;
	private const int HIGH_WATER = 1 << 18;
	private const array FORBIDDEN = array('connection'=>true,'keep-alive'=>true,'proxy-connection'=>true,'transfer-encoding'=>true,'upgrade'=>true);

	private Hpack $encoder;
	private Hpack $decoder;
	private array $streams = array();
	private int $next = 1;
	private int $last = 0;
	private int $sendWindow = 65535;
	private int $receiveWindow;
	private int $unacked = 0;
	private int $peerWindow = 65535;
	private int $peerFrame = 16384;
	private int $peerStreams = 100;
	private string $pending = '';
	private bool $flushing = false;
	private bool $closed = false;
	private bool $draining = false;
	private bool $goaway = false;
	private ? \Throwable $failure = null;
	private ? object $continuation = null;
	private array $pings = array();
	private Waiters $windows;
	private Waiters $slots;
	private Waiters $drained;
	private Waiters $idle;
	private ? string $timer = null;
	private float $active;
	private float $budgetStarted = 0;
	private int $budget = 0;
	private int $resets = 0;
	public ? \Closure $onClose = null;
	private array $stats = array('streams'=>0,'framesIn'=>0,'framesOut'=>0,'resetsIn'=>0,'resetsOut'=>0,'pings'=>0);

	public function __construct(private readonly Connection $connection,private readonly bool $server = false,private readonly ? \Closure $handler = null,private readonly int $maxStreams = 100,private readonly int $window = 1 << 20,private readonly int $maxHeaderSize = 65536,private readonly int $maxBodySize = 0,private readonly float $timeout = 60,private readonly float $idleTimeout = 0,private readonly array $context = array()){
		$this->encoder = new Hpack;
		$this->decoder = new Hpack;
		$this->windows = new Waiters;
		$this->slots = new Waiters;
		$this->drained = new Waiters;
		$this->idle = new Waiters;
		$this->receiveWindow = max(65535,$window * 4);
		$this->active = microtime(true);
	}
	public function start() : self {
		$this->greet();
		async($this->loop(...));
		return $this;
	}
	public function run() : void {
		$this->greet();
		$this->loop();
	}
	private function greet() : void {
		$settings = array(2=>0,3=>$this->maxStreams,4=>$this->window,6=>$this->maxHeaderSize);
		$payload = strval(null);
		foreach($settings as $key => $value){
			if($this->server === false or $key !== 2){
				$payload .= pack('nN',$key,$value);
			}
		}
		$this->write(($this->server ? strval(null) : self::PREFACE).$this->frame(self::SETTINGS,0,0,$payload).$this->frame(self::WINDOW_UPDATE,0,0,pack('N',$this->receiveWindow - 65535)));
		if($this->idleTimeout > 0){
			$reference = \WeakReference::create($this);
			$this->timer = Loop::repeat(max(0.05,$this->idleTimeout / 2),static fn() : null => $reference->get()?->reap());
			Loop::unreference($this->timer);
		}
	}
	private function reap() : void {
		if(empty($this->streams) and microtime(true) - $this->active >= $this->idleTimeout and $this->closed === false){
			$this->write($this->frame(self::GOAWAY,0,0,pack('NN',$this->last,self::NO_ERROR)));
			$this->close(new ClosedError('The idle HTTP/2 connection was closed'));
		}
	}
	private function frame(int $type,int $flags,int $stream,string $payload = '') : string {
		$this->stats['framesOut']++;
		return substr(pack('N',strlen($payload)),1).chr($type).chr($flags).pack('N',$stream).$payload;
	}
	private function write(string $data,bool $wait = false) : void {
		if($this->closed){
			throw $this->failure ?? new ClosedError('The HTTP/2 connection is closed');
		}
		$this->pending .= $data;
		if(strlen($this->pending) > (1 << 24)){
			$this->close(new ProtocolError('The peer does not read the frames that are sent to it',self::ENHANCE_YOUR_CALM));
			return;
		}
		if($this->flushing === false){
			$this->flushing = true;
			async($this->flush(...));
		}
		while($wait and strlen($this->pending) > self::HIGH_WATER and $this->closed === false){
			$this->drained->wait($this->timeout,ambient : false);
		}
	}
	private function flush() : void {
		try {
			while($this->pending !== strval(null) and $this->closed === false){
				$data = $this->pending;
				$this->pending = strval(null);
				$this->connection->write($data,$this->timeout > 0 ? $this->timeout : null);
				$this->drained->wakeAll();
			}
		} catch(\Throwable $error){
			$this->close($error);
		} finally {
			$this->flushing = false;
		}
	}
	private function loop() : void {
		try {
			if($this->server and $this->connection->read(24,$this->timeout) !== self::PREFACE){
				throw new ProtocolError('Invalid HTTP/2 connection preface');
			}
			while($this->closed === false){
				$header = unpack('Nlength/Ctype/Cflags/Nstream',chr(0).$this->connection->read(9,-1));
				$this->stats['framesIn']++;
				if($header['length'] > self::FRAME){
					throw new ProtocolError('The frame is larger than the maximum frame size',self::FRAME_SIZE_ERROR);
				}
				$payload = $header['length'] > 0 ? $this->connection->read($header['length'],$this->timeout) : strval(null);
				$id = $header['stream'] & 0x7fffffff;
				if(is_null($this->continuation) === false and ($header['type'] !== self::CONTINUATION or $id !== $this->continuation->id)){
					throw new ProtocolError('A header block was interrupted by another frame');
				}
				try {
					$this->receive($header['type'],$header['flags'],$id,$payload);
				} catch(ProtocolError $error){
					if($error->stream === 0){
						throw $error;
					}
					$this->reset($error->stream,$error->error,$error);
				}
			}
		} catch(ProtocolError $error){
			try {
				$this->write($this->frame(self::GOAWAY,0,0,pack('NN',$this->last,$error->error).substr($error->getMessage(),0,128)));
				while($this->flushing and $this->closed === false){
					$this->drained->wait(1,ambient : false);
				}
			} catch(\Throwable){
			}
			$this->close($error);
		} catch(\Throwable $error){
			$this->close($this->closed ? null : $error);
		}
	}
	private function spend(int $cost = 1) : void {
		$now = microtime(true);
		if($now - $this->budgetStarted > 10){
			$this->budgetStarted = $now;
			$this->budget = 0;
			$this->resets = 0;
		}
		$this->budget += $cost;
		if($this->budget > 4000){
			throw new ProtocolError('Too many control frames were received',self::ENHANCE_YOUR_CALM);
		}
	}
	private function receive(int $type,int $flags,int $id,string $payload) : void {
		$length = strlen($payload);
		switch($type){
			case self::DATA:
				if($id === 0){
					throw new ProtocolError('A DATA frame was sent on the connection stream');
				}
				$this->receiveWindow -= $length;
				$this->unacked += $length;
				if($this->receiveWindow < 0){
					throw new ProtocolError('The connection flow control window was exceeded',self::FLOW_CONTROL_ERROR);
				}
				if($this->unacked >= $this->window){
					$this->write($this->frame(self::WINDOW_UPDATE,0,0,pack('N',$this->unacked)));
					$this->receiveWindow += $this->unacked;
					$this->unacked = 0;
				}
				$stream = $this->streams[$id] ?? null;
				if(is_null($stream)){
					if($this->isIdle($id)){
						throw new ProtocolError('A DATA frame was sent on an idle stream');
					}
					$this->spend(2);
					return;
				} else if($stream->remoteClosed){
					throw new ProtocolError('A DATA frame was sent on a half closed stream',self::STREAM_CLOSED,$id);
				}
				$data = $payload;
				if($flags & 0x8){
					$pad = $length > 0 ? ord($payload[0]) : 0;
					if($length === 0 or $pad >= $length){
						throw new ProtocolError('Invalid padding of a DATA frame');
					}
					$data = substr($payload,1,$length - 1 - $pad);
				}
				$stream->receiveWindow -= $length;
				if($stream->receiveWindow < 0){
					throw new ProtocolError('The stream flow control window was exceeded',self::FLOW_CONTROL_ERROR,$id);
				}
				$stream->received += strlen($data);
				if(is_null($stream->expected) === false and ($stream->received > $stream->expected or (($flags & 0x1) and $stream->received !== $stream->expected))){
					throw new ProtocolError('The body does not match the content length',self::PROTOCOL_ERROR,$id);
				}
				if($data === strval(null) and ($flags & 0x1) === 0){
					$this->spend(1);
				}
				if($this->maxBodySize > 0 and $stream->received > $this->maxBodySize and is_null($stream->error)){
					$stream->error = new HttpError('The body is larger than the limit of '.$this->maxBodySize.' bytes',413);
					$stream->abandoned = true;
					$stream->queue = array();
				}
				if($stream->abandoned){
					$this->credit($stream,$length);
				} else {
					$this->credit($stream,$length - strlen($data));
					if($data !== strval(null)){
						$stream->queue []= $data;
					}
				}
				if($flags & 0x1){
					$stream->remoteClosed = true;
					$this->settle($stream);
				}
				$stream->waiters->wakeAll();
				break;
			case self::HEADERS:
				if($id === 0){
					throw new ProtocolError('A HEADERS frame was sent on the connection stream');
				}
				if($flags & 0x8){
					$pad = $length > 0 ? ord($payload[0]) : 0;
					if($length === 0 or $pad >= $length){
						throw new ProtocolError('Invalid padding of a HEADERS frame');
					}
					$payload = substr($payload,1,$length - 1 - $pad);
				}
				if($flags & 0x20){
					if(strlen($payload) < 5){
						throw new ProtocolError('Invalid priority of a HEADERS frame',self::FRAME_SIZE_ERROR);
					} else if((unpack('N',$payload)[1] & 0x7fffffff) === $id){
						throw new ProtocolError('A stream can not depend on itself',self::PROTOCOL_ERROR,$id);
					}
					$payload = substr($payload,5);
				}
				$this->continuation = (object) array('id'=>$id,'block'=>$payload,'end'=>boolval($flags & 0x1),'frames'=>0);
				($flags & 0x4) and $this->headers();
				break;
			case self::CONTINUATION:
				if(is_null($this->continuation)){
					throw new ProtocolError('An unexpected CONTINUATION frame was received');
				}
				$this->continuation->block .= $payload;
				if(++$this->continuation->frames > 64 or strlen($this->continuation->block) > $this->maxHeaderSize * 2){
					throw new ProtocolError('The header block is too large',self::ENHANCE_YOUR_CALM);
				}
				($flags & 0x4) and $this->headers();
				break;
			case self::PRIORITY:
				if($id === 0){
					throw new ProtocolError('A PRIORITY frame was sent on the connection stream');
				} else if($length !== 5){
					throw new ProtocolError('Invalid PRIORITY frame',self::FRAME_SIZE_ERROR,$id);
				}
				$this->spend(1);
				break;
			case self::RST_STREAM:
				if($length !== 4){
					throw new ProtocolError('Invalid RST_STREAM frame',self::FRAME_SIZE_ERROR);
				} else if($id === 0 or $this->isIdle($id)){
					throw new ProtocolError('A RST_STREAM frame was sent on an idle stream');
				}
				$this->stats['resetsIn']++;
				$this->spend(1);
				if($this->server and ++$this->resets > max(200,$this->maxStreams * 4)){
					throw new ProtocolError('Too many streams were reset',self::ENHANCE_YOUR_CALM);
				}
				$stream = $this->streams[$id] ?? null;
				if(is_null($stream) === false){
					$code = unpack('N',$payload)[1];
					$this->abort($stream,new ProtocolError('The stream was reset by the peer with the code '.$code,$code,$id,$code === self::REFUSED_STREAM));
				}
				break;
			case self::SETTINGS:
				if($id !== 0){
					throw new ProtocolError('A SETTINGS frame was sent on a stream');
				} else if($flags & 0x1){
					if($length !== 0){
						throw new ProtocolError('Invalid SETTINGS acknowledgement',self::FRAME_SIZE_ERROR);
					}
					break;
				} else if($length % 6 !== 0){
					throw new ProtocolError('Invalid SETTINGS frame',self::FRAME_SIZE_ERROR);
				}
				$this->spend(1);
				foreach(str_split($payload,6) as $entry){
					if($entry === strval(null)){
						continue;
					}
					$setting = unpack('nkey/Nvalue',$entry);
					$value = $setting['value'];
					switch($setting['key']){
						case 1:
							$this->encoder->resize($value);
							break;
						case 2:
							if($value > 1){
								throw new ProtocolError('Invalid ENABLE_PUSH setting');
							}
							break;
						case 3:
							$this->peerStreams = $value;
							break;
						case 4:
							if($value > 0x7fffffff){
								throw new ProtocolError('Invalid INITIAL_WINDOW_SIZE setting',self::FLOW_CONTROL_ERROR);
							}
							foreach($this->streams as $stream){
								$stream->sendWindow += $value - $this->peerWindow;
								if($stream->sendWindow > 0x7fffffff){
									throw new ProtocolError('The stream flow control window overflowed',self::FLOW_CONTROL_ERROR);
								}
							}
							$this->peerWindow = $value;
							break;
						case 5:
							if($value < 16384 or $value > 16777215){
								throw new ProtocolError('Invalid MAX_FRAME_SIZE setting');
							}
							$this->peerFrame = min($value,65536);
							break;
					}
				}
				$this->write($this->frame(self::SETTINGS,0x1,0));
				$this->windows->wakeAll();
				$this->slots->wakeAll();
				break;
			case self::PUSH_PROMISE:
				throw new ProtocolError('Server push is disabled');
			case self::PING:
				if($id !== 0){
					throw new ProtocolError('A PING frame was sent on a stream');
				} else if($length !== 8){
					throw new ProtocolError('Invalid PING frame',self::FRAME_SIZE_ERROR);
				} else if($flags & 0x1){
					$waiters = $this->pings[$payload] ?? null;
					unset($this->pings[$payload]);
					$waiters?->wakeAll(true);
				} else {
					$this->spend(1);
					$this->write($this->frame(self::PING,0x1,0,$payload));
				}
				break;
			case self::GOAWAY:
				if($id !== 0){
					throw new ProtocolError('A GOAWAY frame was sent on a stream');
				} else if($length < 8){
					throw new ProtocolError('Invalid GOAWAY frame',self::FRAME_SIZE_ERROR);
				}
				$info = unpack('Nlast/Ncode',$payload);
				$this->goaway = true;
				foreach($this->streams as $stream){
					if($stream->local and $stream->id > ($info['last'] & 0x7fffffff)){
						$this->abort($stream,new ProtocolError('The server is going away before handling the stream',$info['code'],$stream->id,true));
					}
				}
				$this->slots->wakeAll();
				if(empty($this->streams)){
					$this->close(new ClosedError('The HTTP/2 connection was closed by the peer'.($info['code'] === 0 ? strval(null) : ' with the code '.$info['code'])));
				}
				break;
			case self::WINDOW_UPDATE:
				if($length !== 4){
					throw new ProtocolError('Invalid WINDOW_UPDATE frame',self::FRAME_SIZE_ERROR);
				}
				$increment = unpack('N',$payload)[1] & 0x7fffffff;
				if($id === 0){
					if($increment === 0){
						throw new ProtocolError('A WINDOW_UPDATE frame has no increment');
					}
					$this->sendWindow += $increment;
					if($this->sendWindow > 0x7fffffff){
						throw new ProtocolError('The connection flow control window overflowed',self::FLOW_CONTROL_ERROR);
					}
				} else if($this->isIdle($id)){
					throw new ProtocolError('A WINDOW_UPDATE frame was sent on an idle stream');
				} else if($increment === 0){
					throw new ProtocolError('A WINDOW_UPDATE frame has no increment',self::PROTOCOL_ERROR,$id);
				} else if(isset($this->streams[$id])){
					$this->streams[$id]->sendWindow += $increment;
					if($this->streams[$id]->sendWindow > 0x7fffffff){
						throw new ProtocolError('The stream flow control window overflowed',self::FLOW_CONTROL_ERROR,$id);
					}
				} else {
					$this->spend(1);
				}
				$this->windows->wakeAll();
				break;
		}
	}
	private function isIdle(int $id) : bool {
		return ($id % 2 === 1) === $this->server ? $id > $this->last : $id >= $this->next;
	}
	private function headers() : void {
		$pending = $this->continuation;
		$this->continuation = null;
		$id = $pending->id;
		$oversized = false;
		try {
			$pairs = $this->decoder->decode($pending->block,$this->maxHeaderSize);
		} catch(HttpError $error){
			if($error->getStatus() !== 431){
				throw new ProtocolError($error->getMessage(),self::COMPRESSION_ERROR);
			}
			$oversized = true;
			$pairs = array();
		}
		$stream = $this->streams[$id] ?? null;
		if(is_null($stream)){
			if($this->server === false or $id % 2 === 0){
				if($this->isIdle($id)){
					throw new ProtocolError('A HEADERS frame was sent on an idle stream');
				}
				return;
			} else if($id <= $this->last){
				throw new ProtocolError('A HEADERS frame was sent on a closed stream',self::STREAM_CLOSED);
			}
			$this->last = $id;
			if($this->draining or $this->closed){
				$this->reset($id,self::REFUSED_STREAM);
				return;
			} else if(count($this->streams) >= $this->maxStreams){
				$this->spend(8);
				$this->reset($id,self::REFUSED_STREAM);
				return;
			}
			$stream = $this->open($id,false);
			if($oversized){
				throw new ProtocolError('The header list is too large',self::ENHANCE_YOUR_CALM,$id);
			}
			$request = $this->incoming($stream,$pairs,$pending->end);
			$stream->task = spawn($this->serve(...),$stream,$request);
			return;
		}
		if($oversized){
			throw new ProtocolError('The header list is too large',self::ENHANCE_YOUR_CALM,$id);
		} else if($stream->remoteClosed){
			throw new ProtocolError('A HEADERS frame was sent on a half closed stream',self::STREAM_CLOSED,$id);
		}
		$fields = $this->fields($pairs,$id,$pseudo);
		if(is_null($stream->head) and $this->server === false){
			$status = $pseudo[':status'] ?? strval(null);
			if(preg_match('/^\d{3}$/',$status) !== 1 or count($pseudo) !== 1){
				throw new ProtocolError('The response has an invalid status',self::PROTOCOL_ERROR,$id);
			} else if($status[0] === '1'){
				if($pending->end){
					throw new ProtocolError('An informational response ended the stream',self::PROTOCOL_ERROR,$id);
				}
				return;
			}
			$length = $fields->first('content-length');
			if(is_null($length) === false and $stream->bodiless === false and $status !== '204' and $status !== '304'){
				if(preg_match('/^\d{1,18}$/',$length) !== 1){
					throw new ProtocolError('Invalid content length',self::PROTOCOL_ERROR,$id);
				}
				$stream->expected = intval($length);
			}
			$stream->head = array(intval($status),$fields);
		} else {
			if($pending->end === false or empty($pseudo) === false){
				throw new ProtocolError('Invalid trailer section',self::PROTOCOL_ERROR,$id);
			}
			$trailers = array();
			foreach($fields->pairs(true) as list($name,$value)){
				$trailers[$name] = $value;
			}
			$stream->trailers = $trailers;
		}
		if($pending->end){
			if(is_null($stream->expected) === false and $stream->received !== $stream->expected){
				throw new ProtocolError('The body does not match the content length',self::PROTOCOL_ERROR,$id);
			}
			$stream->remoteClosed = true;
			$this->settle($stream);
		}
		$stream->waiters->wakeAll();
	}
	private function fields(array $pairs,int $id,? array & $pseudo = null) : Headers {
		$pseudo = array();
		$headers = new Headers;
		$regular = false;
		foreach($pairs as list($name,$value)){
			if($name === strval(null) or preg_match('/[A-Z\x00-\x20:]/',substr($name,1)) or isset(self::FORBIDDEN[$name]) or ($name === 'te' and strtolower($value) !== 'trailers')){
				throw new ProtocolError('The header block has an invalid field',self::PROTOCOL_ERROR,$id);
			}
			if($name[0] === chr(58)){
				if($regular or array_key_exists($name,$pseudo)){
					throw new ProtocolError('The header block has invalid pseudo fields',self::PROTOCOL_ERROR,$id);
				}
				$pseudo[$name] = $value;
			} else {
				$regular = true;
				try {
					$headers->add($name,$value);
				} catch(\InvalidArgumentException){
					throw new ProtocolError('The header block has an invalid field',self::PROTOCOL_ERROR,$id);
				}
			}
		}
		return $headers;
	}
	private function open(int $id,bool $local) : object {
		$this->stats['streams']++;
		$this->active = microtime(true);
		return $this->streams[$id] = (object) array('id'=>$id,'local'=>$local,'sendWindow'=>$this->peerWindow,'receiveWindow'=>$this->window,'unacked'=>0,'queue'=>array(),'waiters'=>new Waiters,'head'=>null,'trailers'=>array(),'error'=>null,'task'=>null,'expected'=>null,'received'=>0,'localClosed'=>false,'remoteClosed'=>false,'abandoned'=>false,'bodiless'=>false,'reset'=>false);
	}
	private function incoming(object $stream,array $pairs,bool $end) : Request {
		$id = $stream->id;
		$headers = $this->fields($pairs,$id,$pseudo);
		$method = $pseudo[':method'] ?? strval(null);
		$authority = $pseudo[':authority'] ?? $headers->first('host') ?? strval(null);
		$scheme = $pseudo[':scheme'] ?? strval(null);
		$path = $pseudo[':path'] ?? strval(null);
		if(array_diff_key($pseudo,array(':method'=>1,':scheme'=>1,':authority'=>1,':path'=>1,':protocol'=>1)) or preg_match('/^[!#$%&\'*+\-.^_`|~0-9a-zA-Z]+$/',$method) !== 1 or preg_match('/^[A-Za-z0-9.\-_~]*(?:\[[0-9a-fA-F:.]+\])?(?::\d{1,5})?$/',$authority) !== 1){
			throw new ProtocolError('The request has invalid pseudo fields',self::PROTOCOL_ERROR,$id);
		}
		try {
			if($method === 'CONNECT'){
				$uri = Uri::parse('//'.$authority)->with(scheme : 'https',path : strval(null));
			} else if(in_array($scheme,array('http','https'),true) === false or ($path === chr(42) ? $method !== 'OPTIONS' : str_starts_with($path,'/') === false)){
				throw new \InvalidArgumentException('Invalid target');
			} else {
				$uri = $path === chr(42) ? Uri::parse($scheme.'://'.$authority)->with(path : $path) : Uri::parse($scheme.'://'.($authority === strval(null) ? 'localhost' : $authority).$path);
			}
		} catch(\InvalidArgumentException){
			throw new ProtocolError('The request has an invalid target',self::PROTOCOL_ERROR,$id);
		}
		$headers->has('host') || ($authority === strval(null) || $headers->set('host',$authority));
		count($headers->all('cookie')) > 1 and $headers->set('cookie',implode('; ',$headers->all('cookie')));
		$request = new Request($method,$uri,$headers);
		$request->version = '2';
		$length = $headers->first('content-length');
		if(is_null($length) === false){
			if(preg_match('/^\d{1,18}$/',$length) !== 1 or count($headers->all('content-length')) > 1){
				throw new ProtocolError('Invalid content length',self::PROTOCOL_ERROR,$id);
			}
			$stream->expected = intval($length);
		}
		if($end){
			if(is_null($stream->expected) === false and $stream->expected !== 0){
				throw new ProtocolError('The body does not match the content length',self::PROTOCOL_ERROR,$id);
			}
			$stream->remoteClosed = true;
		} else if($this->maxBodySize > 0 and $stream->expected > $this->maxBodySize){
			$stream->error = new HttpError('The body is larger than the limit of '.$this->maxBodySize.' bytes',413);
			$stream->abandoned = true;
			$request->setBody($this->body($stream));
		} else {
			$request->setBody($this->body($stream));
		}
		foreach($this->context as $name => $value){
			$request->{$name} = $value;
		}
		return $request;
	}
	private function body(object $stream) : Body {
		$reference = null;
		$body = Body::stream(function(? Cancellation $cancellation = null) use($stream,& $reference) : ? string {
			while(true){
				if(empty($stream->queue) === false){
					$chunk = array_shift($stream->queue);
					$this->credit($stream,strlen($chunk));
					return $chunk;
				} else if(is_null($stream->error) === false){
					throw $stream->error;
				} else if($stream->remoteClosed){
					$reference?->get()?->setTrailers($stream->trailers);
					return null;
				}
				$stream->waiters->wait($this->timeout,$cancellation);
			}
		},$stream->expected,function(bool $complete) use($stream) : void {
			$stream->abandoned = true;
			$stream->queue = array();
			if($stream->local){
				if($complete === false or $stream->localClosed === false){
					$this->reset($stream->id,self::CANCEL);
				}
				$this->settle($stream);
			}
		});
		$reference = \WeakReference::create($body);
		return $body;
	}
	private function credit(object $stream,int $bytes) : void {
		$stream->unacked += $bytes;
		if($stream->unacked >= $this->window >> 1 and $stream->remoteClosed === false and $stream->reset === false and $this->closed === false){
			$stream->receiveWindow += $stream->unacked;
			$this->write($this->frame(self::WINDOW_UPDATE,0,$stream->id,pack('N',$stream->unacked)));
			$stream->unacked = 0;
		}
	}
	private function settle(object $stream) : void {
		if(isset($this->streams[$stream->id]) and $stream->local and (($stream->remoteClosed and $stream->localClosed and (empty($stream->queue) or $stream->abandoned)) or $stream->reset)){
			$this->forget($stream);
		}
	}
	private function forget(object $stream) : void {
		if(isset($this->streams[$stream->id])){
			unset($this->streams[$stream->id]);
			$this->active = microtime(true);
			$this->slots->wake();
			if(empty($this->streams)){
				$this->idle->wakeAll();
				if($this->goaway and $this->closed === false){
					$this->close(new ClosedError('The HTTP/2 connection was closed by the peer'));
				}
			}
		}
	}
	private function reset(int $id,int $code,? \Throwable $error = null) : void {
		$stream = $this->streams[$id] ?? null;
		if($this->closed === false and (is_null($stream) or $stream->reset === false)){
			$this->stats['resetsOut']++;
			try {
				$this->write($this->frame(self::RST_STREAM,0,$id,pack('N',$code)));
			} catch(\Throwable){
			}
		}
		if(is_null($stream) === false){
			$this->abort($stream,$error ?? new ProtocolError('The stream was reset',$code,$id));
		}
	}
	private function abort(object $stream,\Throwable $error) : void {
		if($stream->reset === false){
			$stream->reset = true;
			if($stream->local === false or $stream->remoteClosed === false){
				$stream->error ??= $error;
			}
			$stream->localClosed = true;
			if($stream->local or is_null($stream->task)){
				$this->forget($stream);
			} else {
				$stream->task->cancel($error instanceof CancelledError ? $error : new CancelledError('The request was cancelled , '.$error->getMessage(),0,$error));
			}
			$stream->waiters->wakeAll();
			$this->windows->wakeAll();
		}
	}
	private function block(int $id,array $pairs,bool $end) : string {
		$block = $this->encoder->encode($pairs);
		$chunks = $block === strval(null) ? array($block) : str_split($block,$this->peerFrame);
		$data = strval(null);
		foreach($chunks as $index => $chunk){
			$last = $index === count($chunks) - 1;
			$data .= $this->frame($index === 0 ? self::HEADERS : self::CONTINUATION,($last ? 0x4 : 0) | (($index === 0 and $end) ? 0x1 : 0),$id,$chunk);
		}
		return $data;
	}
	private function transmit(object $stream,Body $body,? Cancellation $cancellation = null) : int {
		$id = $stream->id;
		$sent = 0;
		$check = function() use($stream) : void {
			if($stream->reset or $this->closed){
				throw $stream->error ?? $this->failure ?? new ClosedError('The HTTP/2 stream is closed');
			}
		};
		while(is_null($chunk = $body->read($cancellation)) === false){
			$offset = 0;
			$length = strlen($chunk);
			while($offset < $length){
				$check();
				$allowed = min($this->sendWindow,$stream->sendWindow,$this->peerFrame,$length - $offset);
				if($allowed <= 0){
					$this->windows->wait($this->timeout,$cancellation);
					continue;
				}
				$this->sendWindow -= $allowed;
				$stream->sendWindow -= $allowed;
				$this->write($this->frame(self::DATA,0,$id,substr($chunk,$offset,$allowed)),true);
				$offset += $allowed;
			}
			$sent += $length;
		}
		$check();
		$trailers = array();
		foreach($body->getTrailers() as $name => $value){
			$trailers []= array(strtolower(strval($name)),strval($value));
		}
		$stream->localClosed = true;
		$this->write(empty($trailers) ? $this->frame(self::DATA,0x1,$id) : $this->block($id,$trailers,true));
		return $sent;
	}
	public function request(Request $request,? Cancellation $cancellation = null) : Response {
		while(true){
			if($this->closed or $this->goaway or $this->draining){
				throw new HttpError('The HTTP/2 connection is not available',0,$this->failure,true);
			} else if(count($this->streams) < min($this->peerStreams,$this->maxStreams)){
				break;
			}
			$this->slots->wait($this->timeout,$cancellation);
		}
		if($this->next > 0x7ffffffd){
			$this->shutdown();
			throw new HttpError('The HTTP/2 connection ran out of stream identifiers',0,null,true);
		}
		$id = $this->next;
		$this->next += 2;
		$stream = $this->open($id,true);
		$uri = $request->getUri();
		$body = $request->getBody();
		$length = $body->getLength();
		$stream->bodiless = $request->getMethod() === 'HEAD';
		$pairs = array(array(':method',$request->getMethod()),array(':scheme',$uri->isSecure() ? 'https' : 'http'),array(':authority',$request->getHeader('host') ?? $uri->getAuthority()),array(':path',$uri->getTarget()));
		foreach($request->getHeaders()->pairs(true) as list($name,$value)){
			if(isset(self::FORBIDDEN[$name]) or $name === 'host' or $name === 'content-length' or ($name === 'te' and strtolower($value) !== 'trailers')){
				continue;
			} else if($name === 'cookie'){
				foreach(explode('; ',$value) as $crumb){
					$pairs []= array('cookie',$crumb);
				}
			} else {
				$pairs []= array($name,$value);
			}
		}
		if($length > 0 or (is_null($length) === false and in_array($request->getMethod(),array('POST','PUT','PATCH'),true))){
			$pairs []= array('content-length',strval($length));
		}
		try {
			$this->write($this->block($id,$pairs,$length === 0));
			if($length === 0){
				$stream->localClosed = true;
			} else {
				async(function() use($stream,$body) : void {
					try {
						$this->transmit($stream,$body);
						$this->settle($stream);
					} catch(\Throwable $error){
						$this->reset($stream->id,self::CANCEL,$error);
					}
				});
			}
			while(is_null($stream->head)){
				if(is_null($stream->error) === false){
					throw $stream->error;
				}
				$stream->waiters->wait(-1,$cancellation);
			}
		} catch(\Throwable $error){
			$this->reset($id,self::CANCEL,$error);
			throw $error;
		}
		list($status,$headers) = $stream->head;
		$response = new Response($status,$headers);
		$response->version = '2';
		$response->request = $request;
		if($stream->bodiless or $status === 204 or $status === 304 or ($stream->remoteClosed and empty($stream->queue))){
			$stream->abandoned = true;
			$response->getBody()->setTrailers($stream->trailers);
			$stream->remoteClosed ? $this->settle($stream) : $this->reset($id,self::CANCEL);
		} else {
			$response->setBody($this->body($stream));
		}
		return $response;
	}
	private function serve(object $stream,Request $request) : void {
		$request->cancellation = Task::current()?->getCancellation();
		try {
			$response = call_user_func($this->handler,$request);
			if($stream->reset or $this->closed){
				return;
			}
			$headers = $response->getHeaders();
			$status = $response->getStatus();
			$body = $response->getBody();
			$length = $body->getLength();
			$head = $request->getMethod() === 'HEAD';
			$bodiless = ($status === 204 or $status === 304 or $status < 200);
			$empty = ($head or $bodiless or $length === 0);
			$declared = (($head or $status === 304) and $headers->has('content-length'));
			$pairs = array(array(':status',strval($status)));
			foreach($headers->pairs(true) as list($name,$value)){
				if(isset(self::FORBIDDEN[$name]) === false and ($name !== 'content-length' or $declared)){
					$pairs []= array($name,$value);
				}
			}
			$headers->has('date') || $pairs []= array('date',Headers::date());
			if($bodiless === false and $declared === false and is_null($length) === false){
				$pairs []= array('content-length',strval($length));
			}
			$this->write($this->block($stream->id,$pairs,$empty),true);
			if($empty){
				$stream->localClosed = true;
				$body->close();
			} else {
				$stream->sent = $this->transmit($stream,$body,null);
			}
			if($stream->remoteClosed === false and $stream->reset === false){
				$this->reset($stream->id,self::NO_ERROR);
			}
		} catch(\Throwable $error){
			$this->reset($stream->id,$error instanceof CancelledError ? self::CANCEL : self::INTERNAL_ERROR,$error);
		} finally {
			$stream->abandoned = true;
			$stream->queue = array();
			$this->forget($stream);
		}
	}
	public function ping(float $timeout = 5) : float {
		$payload = random_bytes(8);
		$started = microtime(true);
		$this->stats['pings']++;
		$this->pings[$payload] = new Waiters;
		$this->write($this->frame(self::PING,0,0,$payload));
		try {
			if($this->pings[$payload]->wait($timeout) !== true){
				throw $this->failure ?? new ClosedError('The HTTP/2 connection is closed');
			}
		} finally {
			unset($this->pings[$payload]);
		}
		return microtime(true) - $started;
	}
	public function shutdown(float $grace = 0) : void {
		if($this->closed === false and $this->draining === false){
			$this->draining = true;
			try {
				$this->write($this->frame(self::GOAWAY,0,0,pack('NN',$this->last,self::NO_ERROR)));
				if($grace > 0 and empty($this->streams) === false){
					$this->idle->wait($grace,ambient : false);
				}
				while($this->flushing and $this->closed === false){
					$this->drained->wait(1,ambient : false);
				}
			} catch(\Throwable){
			}
		}
		$this->close();
	}
	public function close(? \Throwable $error = null) : void {
		if($this->closed === false){
			$this->closed = true;
			$this->failure = $error ?? new ClosedError('The HTTP/2 connection is closed');
			if(is_null($this->timer) === false){
				Loop::cancel($this->timer);
				$this->timer = null;
			}
			$this->connection->close();
			foreach($this->streams as $stream){
				$this->abort($stream,new HttpError('The HTTP/2 connection was closed , '.$this->failure->getMessage(),0,$this->failure,$stream->local and is_null($stream->head)));
			}
			foreach($this->pings as $waiters){
				$waiters->wakeAll(false);
			}
			$this->windows->wakeAll();
			$this->slots->wakeAll();
			$this->drained->wakeAll();
			$this->idle->wakeAll();
			if(is_null($this->onClose) === false){
				$callback = $this->onClose;
				$this->onClose = null;
				$callback($this);
			}
		}
	}
	public function isClosed() : bool {
		return $this->closed;
	}
	public function isAvailable() : bool {
		return $this->closed === false and $this->goaway === false and $this->draining === false and $this->next <= 0x7ffffffd;
	}
	public function hasCapacity() : bool {
		return $this->isAvailable() and count($this->streams) < min($this->peerStreams,$this->maxStreams);
	}
	public function getStreamCount() : int {
		return count($this->streams);
	}
	public function getConnection() : Connection {
		return $this->connection;
	}
	public function getStats() : array {
		return $this->stats + array('active'=>count($this->streams),'sendWindow'=>$this->sendWindow,'receiveWindow'=>$this->receiveWindow,'pending'=>strlen($this->pending),'closed'=>$this->closed);
	}
	public function __destruct(){
		if(is_null($this->timer) === false){
			Loop::cancel($this->timer);
		}
	}
}

?>