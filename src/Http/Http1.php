<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Http;

use Tak\Asyncio\Cancellation;

use Tak\Asyncio\Socket\Connection;

use Tak\Asyncio\Errors\ClosedError;

use Tak\Asyncio\Errors\TimeoutError;

abstract class Http1 {
	public static function head(Connection $connection,int $limit,? float $timeout = null,? Cancellation $cancellation = null) : ? array {
		$scanned = 0;
		while(true){
			if($connection->buffered() <= $scanned and $connection->fill($timeout,$cancellation) === false){
				if($connection->buffered() === 0){
					return null;
				}
				throw new HttpError('The connection was closed in the middle of the header section',400);
			}
			$buffer = $connection->peek($connection->buffered());
			if($scanned === 0 and ($skip = strspn($buffer,"\r\n")) > 0){
				$connection->read($skip);
				continue;
			}
			$end = strpos($buffer,"\r\n\r\n",max(0,$scanned - 3));
			if($end !== false){
				break;
			} else if(strlen($buffer) > $limit){
				throw new HttpError('The header section is larger than the limit of '.$limit.' bytes',431);
			}
			$scanned = strlen($buffer);
		}
		if($end > $limit){
			throw new HttpError('The header section is larger than the limit of '.$limit.' bytes',431);
		}
		$lines = explode("\r\n",$connection->read($end + 4));
		$start = strval(array_shift($lines));
		$headers = new Headers;
		foreach($lines as $line){
			if($line === strval(null)){
				continue;
			}
			$parts = explode(chr(58),$line,2);
			try {
				count($parts) === 2 ? $headers->add($parts[0],$parts[1]) : throw new \InvalidArgumentException('Invalid header line');
			} catch(\InvalidArgumentException $error){
				throw new HttpError('Malformed header line',400,$error);
			}
		}
		return array($start,$headers);
	}
	public static function framing(Headers $headers,bool $request) : ? int {
		if($headers->has('transfer-encoding')){
			$codings = $headers->tokens('transfer-encoding');
			if($codings !== array('chunked')){
				throw new HttpError('Unsupported transfer encoding',501);
			} else if($headers->has('content-length') and $request){
				throw new HttpError('A message can not have both a content length and a transfer encoding',400);
			}
			return -1;
		} else if($headers->has('content-length')){
			$lengths = array_unique($headers->tokens('content-length'));
			if(count($lengths) !== 1 or preg_match('/^\d{1,18}$/',$lengths[0]) !== 1){
				throw new HttpError('Invalid content length',400);
			}
			return intval($lengths[0]);
		} else {
			return $request ? 0 : null;
		}
	}
	public static function body(Connection $connection,? int $framing,? Cancellation $cancellation = null,int $limit = 0) : Body {
		if($framing === 0){
			return Body::from(null);
		} else if(is_null($framing)){
			$seen = 0;
			return Body::stream(static function(? Cancellation $given = null) use($connection,$cancellation,$limit,& $seen) : ? string {
				$chunk = $connection->chunk(Body::CHUNK,null,$given ?? $cancellation);
				$seen += strlen(strval($chunk));
				if($limit > 0 and $seen > $limit){
					throw new HttpError('The body is larger than the limit of '.$limit.' bytes',413);
				}
				return $chunk;
			});
		} else if($framing > 0){
			if($limit > 0 and $framing > $limit){
				throw new HttpError('The body is larger than the limit of '.$limit.' bytes',413);
			}
			$left = $framing;
			return Body::stream(static function(? Cancellation $given = null) use($connection,$cancellation,& $left) : ? string {
				if($left <= 0){
					return null;
				}
				$chunk = $connection->chunk(min(Body::CHUNK,$left),null,$given ?? $cancellation);
				if(is_null($chunk)){
					throw new HttpError('The connection was closed with '.$left.' bytes of the body missing',400);
				}
				$left -= strlen($chunk);
				return $chunk;
			},$framing);
		}
		$left = $seen = 0;
		$done = false;
		$reference = null;
		$body = Body::stream(static function(? Cancellation $given = null) use($connection,$cancellation,$limit,& $left,& $seen,& $done,& $reference) : ? string {
			$given ??= $cancellation;
			if($done){
				return null;
			}
			if($left === 0){
				$line = $connection->line(4096,null,$given);
				$size = is_null($line) ? strval(null) : trim(explode(chr(59),$line,2)[0]);
				if(preg_match('/^[0-9a-fA-F]{1,15}$/',$size) !== 1){
					throw new HttpError('Malformed chunk size',400);
				}
				$left = intval(hexdec($size));
				if($left === 0){
					$trailers = array();
					for($count = 0;($line = $connection->line(8192,null,$given)) !== strval(null);$count++){
						$parts = is_null($line) ? array() : explode(chr(58),$line,2);
						if(count($parts) !== 2 or $count >= 64){
							throw new HttpError('Malformed trailer section',400);
						}
						$trailers[strtolower(trim($parts[0]))] = trim($parts[1]);
					}
					$reference?->get()?->setTrailers($trailers);
					$done = true;
					return null;
				}
				$seen += $left;
				if($limit > 0 and $seen > $limit){
					throw new HttpError('The body is larger than the limit of '.$limit.' bytes',413);
				}
			}
			$chunk = $connection->chunk(min(Body::CHUNK,$left),null,$given);
			if(is_null($chunk)){
				throw new HttpError('The connection was closed in the middle of a chunk',400);
			}
			$left -= strlen($chunk);
			if($left === 0 and $connection->read(2,null,$given) !== "\r\n"){
				throw new HttpError('Malformed chunk terminator',400);
			}
			return $chunk;
		});
		$reference = \WeakReference::create($body);
		return $body;
	}
	public static function send(Connection $connection,string $head,Body $body,bool $chunked,bool $skip = false,? Cancellation $cancellation = null) : int {
		$sent = 0;
		$pending = $head;
		if($skip === false){
			while(is_null($chunk = $body->read($cancellation)) === false){
				$sent += strlen($chunk);
				$pending .= $chunked ? dechex(strlen($chunk))."\r\n".$chunk."\r\n" : $chunk;
				if(strlen($pending) >= 16384){
					$connection->write($pending,null,$cancellation);
					$pending = strval(null);
				}
			}
			if($chunked){
				$pending .= "0\r\n";
				foreach($body->getTrailers() as $name => $value){
					$pending .= (new Headers(array($name=>$value)));
				}
				$pending .= "\r\n";
			}
		}
		if($pending !== strval(null)){
			$connection->write($pending,null,$cancellation);
		}
		return $sent;
	}
	public static function exchange(Connection $connection,Request $request,string $target,int $maxHeaderSize = 65536,? Cancellation $cancellation = null,? \Closure $done = null,? Cancellation $streaming = null) : Response {
		$headers = clone $request->getHeaders();
		$body = $request->getBody();
		$length = $body->getLength();
		$chunked = false;
		$headers->remove('transfer-encoding','content-length');
		if(is_null($length)){
			$headers->set('transfer-encoding','chunked');
			$chunked = true;
		} else if($length > 0 or in_array($request->getMethod(),array('POST','PUT','PATCH'),true)){
			$headers->set('content-length',$length);
		}
		$head = $request->getMethod().chr(32).$target." HTTP/1.1\r\n".$headers."\r\n";
		$start = null;
		$complete = true;
		$upload = null;
		try {
			if($headers->contains('expect','100-continue') and $length !== 0){
				$connection->write($head,null,$cancellation);
				try {
					$waiting = $connection->peek(1,1.0,$cancellation) !== strval(null);
				} catch(TimeoutError $error){
					$cancellation?->throwIfCancelled();
					$waiting = false;
				}
				if($waiting){
					$start = self::head($connection,$maxHeaderSize,null,$cancellation);
					if(is_array($start) and preg_match('~^HTTP/1\.[01] 100(?: |$)~',$start[0])){
						$start = null;
					} else {
						$complete = false;
					}
				}
				if(is_null($start)){
					self::send($connection,strval(null),$body,$chunked,false,$cancellation);
				}
			} else {
				self::send($connection,$head,$body,$chunked,false,$cancellation);
			}
		} catch(ClosedError $error){
			$upload = $error;
			$complete = false;
		}
		try {
			while(true){
				$start ??= self::head($connection,$maxHeaderSize,null,$cancellation);
				if(is_null($start)){
					throw new HttpError('The server closed the connection without sending a response',0,$upload,true);
				} else if(preg_match('~^HTTP/(1\.[01]) (\d{3})(?: (.*))?$~',$start[0],$match) !== 1){
					throw new HttpError('Malformed status line');
				} else if($match[2][0] === '1' and $match[2] !== '101'){
					$start = null;
					continue;
				}
				break;
			}
		} catch(\Throwable $error){
			if(is_null($upload) === false and $error instanceof HttpError === false){
				throw new HttpError('The connection was closed while sending the request , '.$upload->getMessage(),0,$upload,true);
			}
			throw $error;
		}
		$status = intval($match[2]);
		$response = new Response($status,$start[1],null,$match[3] ?? strval(null));
		$response->version = $match[1];
		$response->request = $request;
		$keep = $match[1] === '1.1' ? $start[1]->contains('connection','close') === false : $start[1]->contains('connection','keep-alive');
		if($request->getMethod() === 'HEAD' or $status === 204 or $status === 304 or $status === 101 or ($request->getMethod() === 'CONNECT' and $status >= 200 and $status < 300)){
			$framing = 0;
		} else {
			$framing = self::framing($start[1],false);
		}
		$reusable = ($keep and $complete and is_null($framing) === false and $status !== 101 and ($framing !== -1 or $start[1]->has('content-length') === false));
		if($status === 101){
			return $response;
		} else if($framing === 0){
			is_null($done) || $done($reusable);
		} else {
			$content = self::body($connection,$framing,$streaming);
			is_null($done) || $content->onClose(static fn(bool $finished) : mixed => $done($reusable and $finished));
			$response->setBody($content);
		}
		return $response;
	}
	public static function request(Connection $connection,int $maxHeaderSize,bool $secure,? float $timeout = null,? Cancellation $cancellation = null,int $maxBodySize = 0,int $maxUriSize = 8192) : ? Request {
		$start = self::head($connection,$maxHeaderSize,$timeout,$cancellation);
		if(is_null($start)){
			return null;
		}
		list($line,$headers) = $start;
		if(preg_match('~^([!#$%&\'*+\-.^_`|\~0-9a-zA-Z]+) (\S+) HTTP/(\d)\.(\d)$~',$line,$match) !== 1){
			throw new HttpError('Malformed request line',400);
		} else if($match[3] !== '1' or ($match[4] !== '0' and $match[4] !== '1')){
			throw new HttpError('Unsupported HTTP version',505);
		} else if(strlen($match[2]) > $maxUriSize){
			throw new HttpError('The request target is longer than the limit of '.$maxUriSize.' bytes',414);
		}
		$hosts = $headers->all('host');
		if(count($hosts) > 1 or (count($hosts) === 0 and $match[4] === '1') or (count($hosts) === 1 and preg_match('/^[A-Za-z0-9.\-_~]*(?:\[[0-9a-fA-F:.]+\])?(?::\d{1,5})?$/',$hosts[0]) !== 1)){
			throw new HttpError('Invalid host header',400);
		}
		$origin = ($secure ? 'https' : 'http').'://'.(empty($hosts[0]) ? 'localhost' : $hosts[0]);
		$target = $match[2];
		try {
			if($target[0] === '/'){
				$uri = Uri::parse($origin.$target);
			} else if($target === chr(42) and $match[1] === 'OPTIONS'){
				$uri = Uri::parse($origin)->with(path : chr(42));
			} else if($match[1] === 'CONNECT'){
				$uri = Uri::parse('//'.$target)->with(scheme : $secure ? 'https' : 'http',path : strval(null));
			} else if(preg_match('~^https?://~i',$target)){
				$uri = Uri::parse($target);
			} else {
				throw new \InvalidArgumentException('Invalid target');
			}
		} catch(\InvalidArgumentException $error){
			throw new HttpError('Malformed request target',400,$error);
		}
		$request = new Request($match[1],$uri,$headers);
		$request->version = $match[3].chr(46).$match[4];
		$framing = self::framing($headers,true);
		if($framing !== 0){
			$request->setBody(self::body($connection,$framing,$cancellation,$maxBodySize));
		}
		return $request;
	}
	public static function respond(Connection $connection,Request $request,Response $response,bool $keep,? Cancellation $cancellation = null,? int & $sent = null) : bool {
		$headers = clone $response->getHeaders();
		$status = $response->getStatus();
		$body = $response->getBody();
		$length = $body->getLength();
		$head = $request->getMethod() === 'HEAD';
		$bodiless = ($status < 200 or $status === 204 or $status === 304);
		$chunked = false;
		$headers->remove('transfer-encoding','connection','keep-alive');
		if($bodiless){
			$status === 304 || $headers->remove('content-length');
		} else if($head){
			(is_null($length) or $headers->has('content-length')) || $headers->set('content-length',$length);
		} else if(is_null($length) === false){
			$headers->set('content-length',$length);
		} else if($request->version === '1.1'){
			$headers->remove('content-length');
			$headers->set('transfer-encoding','chunked');
			$chunked = true;
		} else {
			$headers->remove('content-length');
			$keep = false;
		}
		$headers->default('date',Headers::date());
		if($status === 101){
			$headers->set('connection','upgrade');
		} else if($keep === false){
			$headers->set('connection','close');
		} else if($request->version === '1.0'){
			$headers->set('connection','keep-alive');
		}
		$sent = self::send($connection,'HTTP/1.1 '.$status.chr(32).$response->getReason()."\r\n".$headers."\r\n",$body,$chunked,$bodiless or $head,$cancellation);
		if($bodiless or $head){
			$body->close();
		}
		return $keep;
	}
}

?>