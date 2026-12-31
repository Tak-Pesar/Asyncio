<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database\SQLite;

abstract class Decimal {
	private const array SCALE = array(
		'8049a4ac0c5811ae205b896d','cf42894a5dce35ea52064cad','a76c582338ed2621af2af2b8','873e4f75e2224e685a7744a7',
		'da7f5bf590966848af39a475','b080392cc4349decbd8d794e','8e938662882af53e547eb47b','e65829b3046b0afa0cb4a5a3',
		'ba121a4650e4ddeb92f34d62','964e858c91ba26553a6a07f9','f2d56790ab41c2a2fae27299','c428d05aa4751e4caa97e14c',
		'9e74d1b791e07e48775ea265','cccccccccccccccccccccccc','cecb8f27f4200f3a00000000','a70c3c40a64e6c51999090b6',
		'86f0ac99b4e8dafd69a028bb','da01ee641a708de9e80e6f48','b01ae745b101e9e45ec05dd0','8e41ade9fbebc27d14588f14',
		'e5d3ef282a242e818f1668c9','b9a74a0637ce2ee16d953e2c','95f83d0a1fb69cd94abdaf10','f24a01a73cf2dccfbc633b39',
		'c3b8358109e84f070a862f81','9e19db92b4e31ba96c07a2c2'
	);

	private static array $powers = array();

	public static function digits(float $value) : array {
		$value = abs($value);
		$bits = unpack('J',pack('E',$value))[1];
		$exponent = ($bits >> 52) & 0x7ff;
		$mantissa = $bits & 0x000fffffffffffff;
		if($exponent === 0){
			$exponent = -1074;
			while($mantissa > 0){
				$mantissa <<= 1;
				$exponent--;
			}
		} else {
			$mantissa = ($mantissa << 11) | PHP_INT_MIN;
			$exponent -= 1086;
		}
		$power = 17 - ((($exponent + 63) * 78913) >> 18);
		$high = self::shift(self::join(self::multiply(self::limbs($mantissa),self::limbs(self::power($power)[0])),4),- ($exponent + (($power * 108853) >> 15) + 2));
		$digits = strval(($high >> 1) + ($high & 1));
		$length = strlen($digits);
		$point = $length - $power;
		$round = 17;
		if($digits[15] === '9' and $digits[14] === '9'){
			$keep = 14;
			while($keep > 0 and $digits[$keep - 1] === '9'){
				$keep--;
			}
			if($value === self::binary($keep === 0 ? 1 : intval(substr($digits,0,$keep)) + 1,$point - $keep)){
				$round = $keep + 1;
			}
		} else if($point >= $length or ($digits[15] === '0' and $digits[14] === '0' and $digits[13] === '0')){
			$keep = 13;
			while($digits[$keep - 1] === '0'){
				$keep--;
			}
			if($value === self::binary(intval(substr($digits,0,$keep)),$point - $keep)){
				$round = $keep + 1;
			}
		}
		$up = $digits[$round] >= '5';
		$digits = substr($digits,0,$round);
		if($up){
			$index = $round - 1;
			while($index >= 0 and $digits[$index] === '9'){
				$digits[$index--] = '0';
			}
			if($index < 0){
				$digits = '1'.$digits;
				$point++;
			} else {
				$digits[$index] = chr(ord($digits[$index]) + 1);
			}
		}
		return array(rtrim($digits,'0'),$point);
	}
	private static function binary(int $digits,int $power) : float {
		if($power < -348){
			return 0.0;
		} else if($power > 347){
			return INF;
		}
		$width = 64;
		while(($digits >> ($width - 1)) === 0){
			$width--;
		}
		$binary = ($power * 108853) >> 15;
		$exponent = 53 - $width - $binary;
		if($exponent > 1074){
			if($exponent >= 1130){
				return 0.0;
			}
			$exponent = 1074;
		}
		$drop = 61 - $exponent - $width - $binary;
		list($high,$low) = self::power($power);
		if($low !== 0){
			$high++;
			$low = ~ $low & 0xffffffff;
		}
		$left = self::limbs($digits << (64 - $width));
		$product = self::multiply($left,self::limbs($high));
		$top = self::join($product,4);
		$middle = $product[2] | ($product[3] << 16);
		$sticky = 1;
		if(($top & (PHP_INT_MAX >> (63 - $drop))) === 0){
			$product = self::multiply($left,array($low & 0xffff,$low >> 16));
			$other = $product[4] | ($product[5] << 16);
			$sticky = intval((($middle - $other) & 0xffffffff) > 1);
			$top -= intval($middle < $other);
		}
		$rounded = self::shift($top,$drop) | $sticky;
		if($rounded >= (1 << 55) - 2){
			$rounded = ($rounded >> 1) | ($rounded & 1);
			$exponent--;
		}
		$rounded = ($rounded + 1 + (($rounded >> 2) & 1)) >> 2;
		if($exponent <= -972){
			return INF;
		} else if($rounded & (1 << 52)){
			$rounded = ($rounded & ~ (1 << 52)) | ((1075 - $exponent) << 52);
		}
		return unpack('E',pack('J',$rounded))[1];
	}
	private static function power(int $power) : array {
		if(isset(self::$powers[$power])){
			return self::$powers[$power];
		}
		$rest = ($power % 27 + 27) % 27;
		$base = 5 ** $rest;
		while($base > 0){
			$base <<= 1;
		}
		if($power >= 0 and $power < 27){
			return self::$powers[$power] = array($base,0);
		}
		$scale = array_reverse(array_map(hexdec(...),str_split(self::SCALE[$power === -1 ? 13 : intdiv($power - $rest,27) + 13],4)));
		if($rest === 0 or $power === -1){
			return self::$powers[$power] = array(self::join($scale,2),$scale[0] | ($scale[1] << 16));
		}
		$product = self::multiply($scale,self::limbs($base));
		$high = self::join($product,6);
		$low = $product[4] | ($product[5] << 16);
		if($high >= 0){
			$high = ($high << 1) | ($low >> 31);
			$low = (($low << 1) | 1) & 0xffffffff;
		}
		return self::$powers[$power] = array($high,$low);
	}
	private static function multiply(array $left,array $right) : array {
		$product = array_fill(0,count($left) + count($right),0);
		foreach($left as $i => $a){
			$carry = 0;
			foreach($right as $j => $b){
				$carry += $product[$i + $j] + $a * $b;
				$product[$i + $j] = $carry & 0xffff;
				$carry >>= 16;
			}
			$product[$i + count($right)] = $carry;
		}
		return $product;
	}
	private static function limbs(int $value) : array {
		return array($value & 0xffff,($value >> 16) & 0xffff,($value >> 32) & 0xffff,($value >> 48) & 0xffff);
	}
	private static function join(array $limbs,int $offset) : int {
		return $limbs[$offset] | ($limbs[$offset + 1] << 16) | ($limbs[$offset + 2] << 32) | ($limbs[$offset + 3] << 48);
	}
	private static function shift(int $value,int $bits) : int {
		return $bits === 0 ? $value : ($value >> $bits) & (PHP_INT_MAX >> ($bits - 1));
	}
}

?>