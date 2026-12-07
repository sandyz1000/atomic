import { Context } from "@atomic-compute/js";

const result = new Context().parallelize([1, 2, 3]).map((x: number) => x * 2).collect();
console.log(result);
