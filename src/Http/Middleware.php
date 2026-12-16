<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Http;

use Tak\Asyncio\Errors\TimeoutError;

use function Tak\Asyncio\timeout;

abstract class Middleware {
	public static function cors(array | string $origins = '*',array $methods = array('GET','HEAD','POST','PUT','PATCH','DELETE','OPTIONS'),array $headers = array(),array $exposed = array(),bool $credentials = false,int $maxAge = 600) : \Closure {
		$origins = is_array($origins) ? array_map(strtolower(...),$origins) : $origins;
		return static function(Request $request,callable $next) use($origins,$methods,$headers,$exposed,$credentials,$maxAge) : mixed {
			$origin = $request->getHeader('origin');
			if(is_null($origin)){
				return $next($request);
			}
			$allowed = $origins === chr(42) ? ($credentials ? $origin : chr(42)) : (in_array(strtolower($origin),$origins,true) ? $origin : null);
			$preflight = ($request->getMethod() === 'OPTIONS' and $request->hasHeader('access-control-request-method'));
			if(is_null($allowed)){
				return $preflight ? Response::empty(403) : $next($request);
			}
			$response = $preflight ? Response::empty(204) : Server::normalize($next($request));
			$response->setHeader('access-control-allow-origin',$allowed);
			$allowed === chr(42) || $response->getHeaders()->add('vary','Origin');
			$credentials and $response->setHeader('access-control-allow-credentials','true');
			if($preflight){
				$response->setHeader('access-control-allow-methods',implode(', ',$methods));
				$response->setHeader('access-control-allow-headers',empty($headers) ? strval($request->getHeader('access-control-request-headers',chr(42))) : implode(', ',$headers));
				$response->setHeader('access-control-max-age',$maxAge);
			} else if(empty($exposed) === false){
				$response->setHeader('access-control-expose-headers',implode(', ',$exposed));
			}
			return $response;
		};
	}
	public static function basicAuth(array | callable $users,string $realm = 'Restricted') : \Closure {
		return static function(Request $request,callable $next) use($users,$realm) : mixed {
			$header = strval($request->getHeader('authorization'));
			$decoded = stripos($header,'basic ') === 0 ? base64_decode(substr($header,6),true) : false;
			$parts = is_string($decoded) ? explode(chr(58),$decoded,2) : array();
			if(count($parts) === 2){
				if(is_array($users)){
					$expected = $users[$parts[0]] ?? null;
					$valid = (hash_equals(strval($expected ?? random_bytes(16)),$parts[1]) and is_null($expected) === false);
				} else {
					$valid = $users($parts[0],$parts[1],$request) === true;
				}
				if($valid){
					return $next($request->setAttribute('user',$parts[0]));
				}
			}
			return Response::text('Unauthorized',401,array('www-authenticate'=>'Basic realm="'.addcslashes($realm,'"\\').'", charset="UTF-8"'));
		};
	}
	public static function bearerAuth(callable $verify,string $realm = 'Restricted') : \Closure {
		return static function(Request $request,callable $next) use($verify,$realm) : mixed {
			$header = strval($request->getHeader('authorization'));
			$identity = stripos($header,'bearer ') === 0 ? $verify(trim(substr($header,7)),$request) : null;
			if(is_null($identity) or $identity === false){
				return Response::text('Unauthorized',401,array('www-authenticate'=>'Bearer realm="'.addcslashes($realm,'"\\').'"'));
			}
			return $next($request->setAttribute('user',$identity));
		};
	}
	public static function compress(int $minimum = 1024,int $level = 6,array $types = array('text/','application/json','application/javascript','application/xml','image/svg+xml')) : \Closure {
		return static function(Request $request,callable $next) use($minimum,$level,$types) : mixed {
			$response = Server::normalize($next($request));
			$body = $response->getBody();
			$accepted = array();
			foreach(explode(chr(44),strtolower(strval($request->getHeader('accept-encoding')))) as $item){
				$parts = Headers::parameters(trim($item));
				if(isset($parts[0]) and floatval($parts['q'] ?? 1) > 0){
					$accepted[$parts[0]] = true;
				}
			}
			$encoding = isset($accepted['gzip']) ? 'gzip' : (isset($accepted['deflate']) ? 'deflate' : null);
			$type = strval($response->getHeader('content-type'));
			$length = $body->getLength();
			$response->getHeaders()->add('vary','Accept-Encoding');
			if(is_null($encoding) or function_exists('deflate_init') === false or $request->getMethod() === 'HEAD' or $response->hasHeader('content-encoding') or $response->hasHeader('content-range') or in_array($response->getStatus(),array(204,206,304),true) or $response->getStatus() < 200 or (is_null($length) === false and $length < $minimum) or empty(array_filter($types,static fn(string $prefix) : bool => str_starts_with($type,$prefix)))){
				return $response;
			}
			$response->getHeaders()->set('content-encoding',$encoding)->remove('content-length','accept-ranges');
			if($response->hasHeader('etag') and str_starts_with(strval($response->getHeader('etag')),'W/') === false){
				$response->setHeader('etag','W/'.$response->getHeader('etag'));
			}
			$mode = $encoding === 'gzip' ? ZLIB_ENCODING_GZIP : ZLIB_ENCODING_DEFLATE;
			if($body->isBuffered()){
				return $response->setBody(zlib_encode($body->buffer(),$mode,$level));
			}
			$context = deflate_init($mode,array('level'=>$level));
			return $response->setBody($body->pipe(static fn(? string $chunk) : string => is_null($chunk) ? deflate_add($context,strval(null),ZLIB_FINISH) : deflate_add($context,$chunk,ZLIB_SYNC_FLUSH)));
		};
	}
	public static function rateLimit(float $rate,int $burst = 10,? callable $key = null,int $maxKeys = 10000) : \Closure {
		$buckets = array();
		return static function(Request $request,callable $next) use($rate,$burst,$key,$maxKeys,& $buckets) : mixed {
			$id = strval(is_null($key) ? ($request->client['address'] ?? 'unknown') : $key($request));
			$now = microtime(true);
			list($tokens,$updated) = $buckets[$id] ?? array(floatval($burst),$now);
			unset($buckets[$id]);
			$tokens = min(floatval($burst),$tokens + ($now - $updated) * $rate);
			if(count($buckets) >= $maxKeys){
				array_shift($buckets);
			}
			if($tokens < 1){
				$buckets[$id] = array($tokens,$now);
				return Response::text('Too Many Requests',429,array('retry-after'=>strval(max(1,intval(ceil((1 - $tokens) / $rate))))));
			}
			$buckets[$id] = array($tokens - 1,$now);
			return $next($request);
		};
	}
	public static function timeout(float $seconds,int $status = 503) : \Closure {
		return static function(Request $request,callable $next) use($seconds,$status) : mixed {
			try {
				return timeout(static fn() : Response => Server::normalize($next($request)),$seconds);
			} catch(TimeoutError){
				return Response::text('The request took too long',$status);
			}
		};
	}
	public static function bodyLimit(int $bytes) : \Closure {
		return static function(Request $request,callable $next) use($bytes) : mixed {
			$length = $request->getBody()->getLength() ?? intval($request->getHeader('content-length'));
			if($length > $bytes){
				return Response::text('Content Too Large',413,array('connection'=>'close'));
			}
			$request->limit = $bytes;
			return $next($request);
		};
	}
	public static function conditional() : \Closure {
		return static function(Request $request,callable $next) : mixed {
			$response = Server::normalize($next($request));
			if(in_array($request->getMethod(),array('GET','HEAD'),true) === false or $response->getStatus() !== 200 or $response->getBody()->isBuffered() === false){
				return $response;
			}
			$response->getHeaders()->default('etag','W/"'.substr(sha1($response->getBody()->buffer()),0,27).'"');
			$tags = array_map(static fn(string $tag) : string => preg_replace('~^w/~',strval(null),$tag),$request->getHeaders()->tokens('if-none-match'));
			if(in_array(chr(42),$tags,true) or in_array(strtolower(preg_replace('~^W/~',strval(null),strval($response->getHeader('etag')))),$tags,true)){
				return new Response(304,$response->getHeaders()->remove('content-length','content-type'));
			}
			return $response;
		};
	}
	public static function headers(iterable $headers) : \Closure {
		return static function(Request $request,callable $next) use($headers) : mixed {
			$response = Server::normalize($next($request));
			foreach($headers as $name => $value){
				$response->getHeaders()->default($name,$value);
			}
			return $response;
		};
	}
	public static function secure(int $maxAge = 31536000) : \Closure {
		return self::headers(array('x-content-type-options'=>'nosniff','x-frame-options'=>'DENY','referrer-policy'=>'no-referrer','strict-transport-security'=>'max-age='.$maxAge));
	}
}

?>